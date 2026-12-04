from __future__ import annotations

import hashlib
import logging
import os
import time
from typing import Any

from . import errors
from .errors import AttemptFenced, AttemptRetired, KairoAPIError, NoContinuationError
from .runtime import (
    AttemptSession,
    CommandContext,
    _current_process_identity,
    _stop_signal_context,
    normalize_suspend_result,
    stop_requested,
    merge_stream_positions,
    stream_positions,
    suspend_payload,
)

_log = logging.getLogger("kairo_sdk.torch")


def _gang_env() -> tuple[int, int, bool] | None:
    size = int(os.environ.get("KAIRO_GANG_SIZE") or 0)
    if size < 2:
        return None
    member = int(os.environ.get("KAIRO_GANG_RANK") or 0)
    first = int(os.environ.get("LOCAL_RANK") or 0) == 0
    return member, size, first


class DistributedAdapter:

    def __init__(self, session: AttemptSession) -> None:
        if not session.managed:
            raise ValueError("DistributedAdapter requires a managed AttemptSession")
        self.session = session
        self._stop_signal_handled = False
        self._registered = False
        self._pending_publication: tuple[str, str, dict[str, Any]] | None = None
        self._gang = _gang_env()
        self._gang_commands: dict[str, dict[str, Any]] = {}
        self._gang_suspend_published = False

    @staticmethod
    def _distribution():
        import torch.distributed as dist

        return dist, dist.is_available() and dist.is_initialized()

    def start(self) -> None:
        if self._registered:
            return
        if self._gang is not None:
            self._gang_start()
            return
        dist, distributed = self._distribution()
        rank = dist.get_rank() if distributed else 0
        world_size = dist.get_world_size() if distributed else 1
        local = {
            "rank": rank,
            "pid": os.getpid(),
            "identity": _current_process_identity(),
        }
        registrations: list[Any] = [None for _ in range(world_size)]
        if distributed:
            dist.all_gather_object(registrations, local)
        else:
            registrations[0] = local

        error: str | None = None
        if rank == 0:
            try:
                for item in registrations:
                    self.session.register_process(
                        rank=item["rank"],
                        pid=item["pid"],
                        process_identity=item["identity"],
                    )
            except Exception as exc:
                self.session.last_control_error = exc
                error = f"Kairo process registration failed: {exc}"
        status = [error]
        if distributed:
            dist.broadcast_object_list(status, src=0)
        if status[0] is not None:
            raise RuntimeError(status[0])
        if rank == 0:
            self.session.start()
        self._registered = True

    def close(self) -> None:
        if self._gang is not None:
            if self._gang[2]:
                self.session.close()
            return
        dist, distributed = self._distribution()
        rank = dist.get_rank() if distributed else 0
        if rank == 0:
            self.session.close()

    def local_continuation(
        self, dest_dir: str | os.PathLike[str], *, chunk_bytes: int = 64 << 20
    ) -> str | None:
        del dest_dir, chunk_bytes
        return self.session.input_continuation_ref or None

    def _try_ack(
        self, command_id: str, phase: str, payload: dict[str, Any] | None = None
    ) -> str:
        try:
            self.session._ack(command_id, phase, payload)
        except (AttemptRetired, AttemptFenced):
            return "terminal"
        except KairoAPIError as exc:
            self.session.last_control_error = exc
            return "gone" if exc.classification == errors.GONE else "failed"
        except Exception as exc:
            self.session.last_control_error = exc
            return "failed"
        self.session.last_control_error = None
        return "ok"

    def safe_point(self, checkpoint, progress: dict[str, Any] | None = None, streams: Any = ()) -> bool:
        self.start()
        if self._gang is not None:
            return self._gang_safe_point(checkpoint, progress)
        dist, distributed = self._distribution()
        rank = dist.get_rank() if distributed else 0

        envelope: list[Any] = [None]
        if rank == 0:
            envelope[0] = self._poll_on_rank_zero(progress)
        if distributed:
            dist.broadcast_object_list(envelope, src=0)
        message = envelope[0]
        _raise_terminal(self.session, message["terminal"])
        if message.get("error"):
            raise RuntimeError(message["error"])
        published = message.get("published")
        if published is not None:
            if published["kind"] == "suspend":
                self.session.suspend_handled = True
                return True
        raw = message["command"]
        if raw is None and message["stop"]:
            return self._checkpoint_for_stop_signal(checkpoint, dist, distributed, rank)
        if raw is None:
            return False

        context = CommandContext(
            execution_id=self.session.execution_id,
            attempt_id=self.session.attempt_id,
            **raw,
        )
        stop, _ = self._checkpoint_ranks(context, checkpoint, streams, dist, distributed, rank)
        return stop

    def checkpoint_now(
        self,
        checkpoint,
        progress: dict[str, Any] | None = None,
        streams: Any = (),
        *,
        reason: str = "",
        wait_seconds: float = 600.0,
    ) -> bool:
        self.start()
        dist, distributed = self._distribution()
        rank = dist.get_rank() if distributed else 0
        deadline = time.monotonic() + wait_seconds
        envelope: list[Any] = [None]
        if rank == 0:
            envelope[0] = self._request_on_rank_zero(progress, reason, deadline)
        if distributed:
            dist.broadcast_object_list(envelope, src=0)
        message = envelope[0]
        _raise_terminal(self.session, message["terminal"])
        raw = message["command"]
        if raw is None:
            return False
        context = CommandContext(
            execution_id=self.session.execution_id,
            attempt_id=self.session.attempt_id,
            **raw,
        )
        _, published = self._checkpoint_ranks(context, checkpoint, streams, dist, distributed, rank, deadline)
        return published

    def _checkpoint_ranks(
        self, context: CommandContext, checkpoint, streams, dist, distributed: bool, rank: int, deadline: float | None = None
    ) -> tuple[bool, bool]:
        result = None
        local_error: str | None = None
        local_positions: dict[str, list[dict[str, int]]] = {}
        try:
            result = normalize_suspend_result(checkpoint(context))
            local_positions = stream_positions(tuple(streams))
        except Exception as exc:
            local_error = f"rank {rank} checkpoint failed: {type(exc).__name__}: {exc}"

        local = (local_error, local_positions)
        gathered: list[Any] = [None] * (dist.get_world_size() if distributed else 1)
        if distributed:
            dist.all_gather_object(gathered, local)
        else:
            gathered[0] = local
        failures = [error for error, _ in gathered if error is not None]
        positions: dict[str, dict[str, Any]] = {}
        if not failures:
            try:
                positions = merge_stream_positions(by_name for _, by_name in gathered)
            except ValueError as exc:
                failures = [f"stream positions: {exc}"]
        if failures:
            reason = "; ".join(failures)
            if rank == 0:
                self._try_ack(context.command_id, "rejected", {"reason": reason})
            if context.kind == "checkpoint":
                self.session.last_checkpoint_error = RuntimeError(reason)
                _log.warning("Kairo checkpoint %s failed; every rank carries on: %s", context.command_id, reason)
                return False, False
            raise RuntimeError(reason)

        if distributed:
            dist.barrier()
        outcome: dict[str, Any] = {"ok": False, "no_continuation": False, "terminal": None, "continuation_ref": None}
        if rank == 0:
            assert result is not None
            if not result.continuation_ref:
                self._try_ack(context.command_id, "rejected", {"reason": "no continuation_ref"})
                outcome["no_continuation"] = True
            else:
                payload = suspend_payload(result, positions)
                status = self._try_ack(context.command_id, "checkpointed", payload)
                delay = 1.0
                while deadline is not None and status == "failed" and self._unanswered() and time.monotonic() < deadline:
                    time.sleep(min(delay, max(deadline - time.monotonic(), 0)))
                    delay = min(delay * 2, 30.0)
                    status = self._try_ack(context.command_id, "checkpointed", payload)
                outcome["ok"] = status == "ok"
                outcome["continuation_ref"] = result.continuation_ref
                if status == "terminal":
                    outcome["terminal"] = _terminal_message(self.session)
                elif status == "failed" and self._unanswered():
                    self._pending_publication = (context.command_id, context.kind, payload)
        acknowledgement = [outcome]
        if distributed:
            dist.broadcast_object_list(acknowledgement, src=0)
        outcome = acknowledgement[0]
        _raise_terminal(self.session, outcome["terminal"])
        if outcome["no_continuation"]:
            message = f"rank 0 checkpoint returned no continuation_ref for command {context.command_id}"
            if context.kind == "checkpoint":
                self.session.last_checkpoint_error = NoContinuationError(message)
                _log.warning("Kairo checkpoint %s published nothing; every rank carries on", context.command_id)
                return False, False
            raise NoContinuationError(message)
        if context.kind == "checkpoint":
            return False, bool(outcome["ok"])
        if outcome["ok"]:
            self.session.suspend_handled = True
        return bool(outcome["ok"]), bool(outcome["ok"])

    def _request_on_rank_zero(self, progress: dict[str, Any] | None, reason: str, deadline: float) -> dict[str, Any]:
        session = self.session
        message: dict[str, Any] = {"command": None, "terminal": None}
        if progress is not None:
            session.set_progress(progress)
        if session._terminal_error is not None:
            message["terminal"] = _terminal_message(session)
            return message
        try:
            raw = session._request_checkpoint(reason, deadline)
        except (AttemptRetired, AttemptFenced):
            message["terminal"] = _terminal_message(session)
            return message
        except Exception as exc:
            session.last_control_error = exc
            _log.warning("Kairo checkpoint not requested: %s", exc)
            return message
        if raw is None:
            return message
        command_id = str(raw["id"])
        status = self._try_ack(command_id, "accepted")
        if status == "ok":
            status = self._try_ack(command_id, "checkpointing")
        if status == "terminal":
            message["terminal"] = _terminal_message(session)
            return message
        if status == "gone" or (status == "failed" and not self._unanswered()):
            return message
        message["command"] = {
            "command_id": command_id,
            "kind": str(raw.get("kind") or "checkpoint"),
            "reason": str(raw.get("reason") or ""),
            "delivery_count": int(raw.get("delivery_count") or 0),
        }
        return message

    def _unanswered(self) -> bool:
        error = self.session.last_control_error
        return error is not None and errors.classify(error) in (errors.TRANSIENT, errors.RETRY_LATER)

    def _checkpoint_for_stop_signal(self, checkpoint, dist, distributed: bool, rank: int) -> bool:
        if not self._stop_signal_handled:
            local_error: str | None = None
            try:
                checkpoint(_stop_signal_context(self.session))
            except Exception as exc:
                local_error = f"rank {rank} checkpoint failed: {type(exc).__name__}: {exc}"
            errors_by_rank: list[Any] = [None] * (dist.get_world_size() if distributed else 1)
            if distributed:
                dist.all_gather_object(errors_by_rank, local_error)
                dist.barrier()
            else:
                errors_by_rank[0] = local_error
            self._stop_signal_handled = True
            failures = [error for error in errors_by_rank if error is not None]
            if failures:
                raise RuntimeError("; ".join(failures))
        return True

    def _poll_on_rank_zero(self, progress: dict[str, Any] | None) -> dict[str, Any]:
        session = self.session
        message: dict[str, Any] = {"command": None, "stop": False, "terminal": None, "published": None}
        if progress is not None:
            session.set_progress(progress)
        if session._terminal_error is not None:
            message["terminal"] = _terminal_message(session)
            return message
        if self._pending_publication is not None:
            command_id, kind, payload = self._pending_publication
            status = self._try_ack(command_id, "checkpointed", payload)
            if status == "terminal":
                message["terminal"] = _terminal_message(session)
                return message
            if status == "failed" and self._unanswered():
                return message
            self._pending_publication = None
            if status == "ok":
                message["published"] = {"kind": kind, "continuation_ref": payload.get("continuation_ref")}
                return message
        now = time.monotonic()
        if now - session._last_poll >= session.poll_interval_seconds:
            session._last_poll = now
            try:
                commands = session.poll_commands()
                session.last_control_error = None
            except (AttemptRetired, AttemptFenced):
                message["terminal"] = _terminal_message(session)
                return message
            except Exception as exc:
                if not session._unavailable(exc):
                    session.last_control_error = exc
                    message["error"] = f"Kairo commands not read: {type(exc).__name__}: {exc}"
                    return message
                commands = []
            for raw in commands:
                kind = str(raw.get("kind") or "")
                if kind not in ("suspend", "checkpoint"):
                    _log.debug(
                        "skipping Kairo command %s of unknown kind %r", raw.get("id"), raw.get("kind")
                    )
                    continue
                command_id = str(raw["id"])
                status = self._try_ack(command_id, "accepted")
                if status == "ok":
                    status = self._try_ack(command_id, "checkpointing")
                if status == "terminal":
                    message["terminal"] = _terminal_message(session)
                    return message
                if status == "gone":
                    continue
                message["command"] = {
                    "command_id": command_id,
                    "kind": kind,
                    "reason": str(raw.get("reason") or ""),
                    "delivery_count": int(raw.get("delivery_count") or 0),
                }
                return message
        message["stop"] = stop_requested()
        return message



    def _gang_start(self) -> None:
        dist, distributed = self._distribution()
        if not distributed:
            raise RuntimeError("a gang's DistributedAdapter needs torch.distributed initialized across every member")
        member, members, first = self._gang
        world = dist.get_world_size()
        local = {"rank": dist.get_rank(), "pid": os.getpid(), "identity": _current_process_identity(), "member": member, "first": first}
        registrations: list[Any] = [None] * world
        dist.all_gather_object(registrations, local)
        firsts = sorted(item["member"] for item in registrations if item["first"])
        error: str | None = None
        if firsts != list(range(members)):
            error = f"a gang of {members} members needs one first process (LOCAL_RANK 0) in each, found members {firsts}"
        elif first:
            try:
                for item in registrations:
                    if item["member"] == member:
                        self.session.register_process(rank=item["rank"], pid=item["pid"], process_identity=item["identity"])
            except BaseException as exc:
                self.session.last_control_error = exc
                error = f"member {member}: Kairo process registration failed: {exc}"
        errors_by_rank: list[Any] = [None] * world
        dist.all_gather_object(errors_by_rank, error)
        failures = list(dict.fromkeys(e for e in errors_by_rank if e))
        if failures:
            raise RuntimeError("; ".join(failures))
        if first:
            self.session.start()
        self._registered = True

    def _gang_poll(self, progress: dict[str, Any] | None) -> dict[str, Any]:
        session = self.session
        member = self._gang[0]
        state: dict[str, Any] = {"member": member, "suspend": None, "checkpoint": None, "stop": False,
                                 "terminal": None, "published": self._gang_suspend_published, "pending": False,
                                 "refused": None}
        if progress is not None:
            session.set_progress(progress)
        if session._terminal_error is not None:
            state["terminal"] = _terminal_message(session)
            return state
        if self._pending_publication is not None:
            command_id, kind, payload = self._pending_publication
            status = self._try_ack(command_id, "checkpointed", payload)
            if status == "terminal":
                state["terminal"] = _terminal_message(session)
                return state
            if status == "failed" and self._unanswered():
                state["pending"] = True
                return state
            self._pending_publication = None
            if status == "ok" and kind == "suspend":
                self._gang_suspend_published = state["published"] = True
            elif status != "ok":
                state["refused"] = {"kind": kind, "reason": f"member {member}: its part was refused ({status})"}
            self._gang_commands.pop(kind, None)
        now = time.monotonic()
        if now - session._last_poll >= session.poll_interval_seconds:
            session._last_poll = now
            try:
                commands = session.poll_commands()
                session.last_control_error = None
            except (AttemptRetired, AttemptFenced):
                state["terminal"] = _terminal_message(session)
                return state
            except BaseException as exc:
                session.last_control_error = exc
                commands = []
            for raw in commands:
                kind = str(raw.get("kind") or "")
                if kind not in ("suspend", "checkpoint"):
                    continue
                command_id = str(raw["id"])
                held = self._gang_commands.get(kind)
                if held is not None and held["command_id"] == command_id:
                    continue
                status = self._try_ack(command_id, "accepted")
                if status == "ok":
                    status = self._try_ack(command_id, "checkpointing")
                if status == "terminal":
                    state["terminal"] = _terminal_message(session)
                    return state
                if status == "gone":
                    continue
                self._gang_commands[kind] = {
                    "command_id": command_id,
                    "kind": kind,
                    "reason": str(raw.get("reason") or ""),
                    "delivery_count": int(raw.get("delivery_count") or 0),
                }
        state["suspend"] = self._gang_commands.get("suspend")
        state["checkpoint"] = self._gang_commands.get("checkpoint")
        state["stop"] = stop_requested()
        return state

    def _gang_safe_point(self, checkpoint, progress: dict[str, Any] | None) -> bool:
        dist, _ = self._distribution()
        member, members, first = self._gang
        rank, world = dist.get_rank(), dist.get_world_size()
        gathered: list[Any] = [None] * world
        dist.all_gather_object(gathered, self._gang_poll(progress) if first else None)
        said = {state["member"]: state for state in gathered if state is not None}
        for state in said.values():
            _raise_terminal(self.session, state["terminal"])
        refused = [state["refused"] for state in said.values() if state["refused"]]
        if any(r["kind"] == "suspend" for r in refused):
            raise RuntimeError("; ".join(r["reason"] for r in refused))
        if all(said[m]["published"] for m in range(members)):
            self.session.suspend_handled = True
            return True
        if any(state["published"] or state["pending"] for state in said.values()):
            return False
        suspends = [said[m]["suspend"] for m in range(members)]
        checkpoints = [said[m]["checkpoint"] for m in range(members)]
        if all(suspends):
            commands = suspends
        elif all(checkpoints):
            commands = checkpoints
        elif any(state["stop"] for state in said.values()):
            return self._checkpoint_for_stop_signal(checkpoint, dist, True, rank)
        else:
            return False
        kind = commands[0]["kind"]
        round_id = hashlib.sha256("|".join(c["command_id"] for c in commands).encode()).hexdigest()[:16]
        context = CommandContext(execution_id=self.session.execution_id, attempt_id=self.session.attempt_id, **commands[member])
        result = None
        local_error: str | None = None
        try:
            result = normalize_suspend_result(checkpoint(context))
        except BaseException as exc:
            local_error = f"member {member} rank {rank} checkpoint failed: {type(exc).__name__}: {exc}"
        errors_by_rank: list[Any] = [None] * world
        dist.all_gather_object(errors_by_rank, local_error)
        failures = [e for e in errors_by_rank if e is not None]
        if failures:
            reason = "; ".join(failures)
            if first:
                self._try_ack(context.command_id, "rejected", {"reason": reason})
                self._gang_commands.pop(kind, None)
            if kind == "checkpoint":
                self.session.last_checkpoint_error = RuntimeError(reason)
                _log.warning("Kairo gang checkpoint failed; every rank carries on: %s", reason)
                return False
            raise RuntimeError(reason)
        dist.barrier()
        outcome: dict[str, Any] | None = None
        if first:
            outcome = {"member": member, "ok": False, "no_continuation": False, "terminal": None, "refused": False}
            assert result is not None
            if not result.continuation_ref:
                self._try_ack(context.command_id, "rejected", {"reason": "no continuation_ref on the member's first process"})
                outcome["no_continuation"] = True
                self._gang_commands.pop(kind, None)
            else:
                payload = suspend_payload(result, {})
                payload["gang"] = {"round": round_id, "rank": member, "size": members}
                status = self._try_ack(context.command_id, "checkpointed", payload)
                outcome["ok"] = status == "ok"
                if status == "terminal":
                    outcome["terminal"] = _terminal_message(self.session)
                elif status == "failed" and self._unanswered():
                    self._pending_publication = (context.command_id, kind, payload)
                elif kind == "suspend" and outcome["ok"]:
                    self._gang_suspend_published = True
                elif not outcome["ok"]:
                    outcome["refused"] = True
                if self._pending_publication is None:
                    self._gang_commands.pop(kind, None)
        outcomes: list[Any] = [None] * world
        dist.all_gather_object(outcomes, outcome)
        by_member = {o["member"]: o for o in outcomes if o is not None}
        for o in by_member.values():
            _raise_terminal(self.session, o["terminal"])
        if any(o["refused"] for o in by_member.values()):
            message = f"a member's part of the gang's {kind} was refused: the round is not the gang's"
            if kind == "checkpoint":
                self.session.last_checkpoint_error = RuntimeError(message)
                _log.warning("Kairo gang checkpoint incomplete; every rank carries on")
                return False
            raise RuntimeError(message)
        if any(o["no_continuation"] for o in by_member.values()):
            message = f"a member's first process returned no continuation_ref for the gang's {kind}"
            if kind == "checkpoint":
                self.session.last_checkpoint_error = NoContinuationError(message)
                _log.warning("Kairo gang checkpoint published nothing; every rank carries on")
                return False
            raise NoContinuationError(message)
        if kind == "checkpoint":
            return False
        if all(by_member[m]["ok"] for m in range(members)):
            self.session.suspend_handled = True
            return True
        return False


def _raise_rank_errors(errors) -> None:
    failures = [error for error in errors if error]
    if failures:
        raise RuntimeError("; ".join(failures))


def _terminal_message(session: AttemptSession) -> dict[str, Any] | None:
    error = session._terminal_error
    if error is None:
        return None
    return {
        "retired": isinstance(error, AttemptRetired),
        "status": error.status,
        "code": error.code,
        "message": error.message,
        "detail": error.detail,
    }


def _raise_terminal(session: AttemptSession, message: dict[str, Any] | None) -> None:
    if message is None:
        return
    if session._terminal_error is not None:
        raise session._terminal_error
    error_type = AttemptRetired if message["retired"] else AttemptFenced
    raise error_type(
        message["status"],
        message["code"],
        message["message"],
        detail=message["detail"],
        role=errors.WORKER,
    )
