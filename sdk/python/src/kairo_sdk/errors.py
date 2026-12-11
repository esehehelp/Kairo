from __future__ import annotations

import http.client
import json
import socket
import ssl
import urllib.error
from typing import Any

TRANSIENT = "transient"
PERMANENT = "permanent"
RETIRED = "retired"
FENCED = "fenced"
GONE = "gone"
RETRY_LATER = "retry_later"

WORKER = "worker"
OPERATOR = "operator"

_TRANSIENT_SSL_ERRORS = (
    ssl.SSLEOFError,
    ssl.SSLZeroReturnError,
    ssl.SSLSyscallError,
    ssl.SSLWantReadError,
    ssl.SSLWantWriteError,
)

_FENCING_CODES = frozenset({"stale_epoch", "execution_started"})


class KairoAPIError(RuntimeError):

    def __init__(
        self,
        status: int,
        code: str = "",
        message: str = "",
        *,
        detail: str | None = None,
        role: str = OPERATOR,
    ) -> None:
        self.status = int(status)
        self.code = code or ""
        self.message = message or ""
        self.role = role
        self.classification = classify_status(self.status, self.code, role=role)
        if detail is None:
            detail = json.dumps({"error": self.message, "code": self.code})
        self.detail = detail
        super().__init__(f"Kairo API returned HTTP {self.status}: {detail}")


class AttemptRetired(KairoAPIError):
    pass


class AttemptFenced(KairoAPIError):
    pass


class NoContinuationError(ValueError):
    pass


class ServiceUnavailable(KairoAPIError):

    def __init__(
        self,
        status: int,
        code: str = "",
        message: str = "",
        *,
        detail: str | None = None,
        role: str = OPERATOR,
        reason: str = "",
        task: str = "",
        retry_after: float | None = None,
    ) -> None:
        super().__init__(status, code, message, detail=detail, role=role)
        self.reason = reason
        self.task = task
        self.retry_after = retry_after


def service_unavailable(
    status: int, body: bytes, headers: Any = None
) -> ServiceUnavailable | None:
    if status != 503:
        return None
    detail = body.decode("utf-8", errors="replace")
    try:
        decoded: Any = json.loads(detail) if detail else None
    except ValueError:
        return None
    if not isinstance(decoded, dict) or decoded.get("code") != "service_unavailable":
        return None
    retry_after = None
    raw = headers.get("Retry-After") if headers is not None else None
    if raw is not None:
        try:
            retry_after = max(0.0, float(raw))
        except ValueError:
            retry_after = None
    return ServiceUnavailable(
        status,
        "service_unavailable",
        str(decoded.get("error") or ""),
        detail=detail,
        reason=str(decoded.get("reason") or ""),
        task=str(decoded.get("task") or ""),
        retry_after=retry_after,
    )


def api_error(status: int, body: bytes | str, *, role: str = OPERATOR) -> KairoAPIError:
    detail = body.decode("utf-8", errors="replace") if isinstance(body, bytes) else body
    code = message = ""
    try:
        decoded: Any = json.loads(detail) if detail else None
    except ValueError:
        decoded = None
    if isinstance(decoded, dict):
        code = str(decoded.get("code") or "")
        message = str(decoded.get("error") or "")
    if not message:
        message = detail.strip()
    classification = classify_status(status, code, role=role)
    error_type = {RETIRED: AttemptRetired, FENCED: AttemptFenced}.get(
        classification, KairoAPIError
    )
    return error_type(status, code, message, detail=detail, role=role)


def classify_status(status: int, code: str = "", *, role: str = WORKER) -> str:
    if role not in (WORKER, OPERATOR):
        raise ValueError(f"role must be 'worker' or 'operator', not {role!r}")
    worker = role == WORKER
    if status >= 500 or status == 429:
        return TRANSIENT
    if status == 423:
        return RETRY_LATER
    if worker and status == 401:
        return RETIRED
    if worker and status == 409 and code in _FENCING_CODES:
        return FENCED
    if worker and status == 404:
        return GONE
    return PERMANENT


def transport_kind(error: BaseException) -> str | None:
    if isinstance(error, urllib.error.HTTPError):
        return None
    if isinstance(error, urllib.error.URLError):
        reason = error.reason
        if isinstance(reason, BaseException):
            return transport_kind(reason) or "network"
        return "invalid"
    if isinstance(error, ssl.SSLCertVerificationError):
        return "tls_verify"
    if isinstance(error, _TRANSIENT_SSL_ERRORS):
        return "reset"
    if isinstance(error, ssl.SSLError):
        return "tls_handshake"
    if isinstance(error, socket.gaierror):
        return "dns"
    if isinstance(error, ConnectionRefusedError):
        return "refused"
    if isinstance(error, (ConnectionResetError, ConnectionAbortedError, BrokenPipeError)):
        return "reset"
    if isinstance(error, TimeoutError):
        return "timeout"
    if isinstance(error, (OSError, http.client.HTTPException)):
        return "network"
    return None


_TRANSPORT_CLASSES = {
    "refused": TRANSIENT,
    "reset": TRANSIENT,
    "timeout": TRANSIENT,
    "dns": TRANSIENT,
    "network": TRANSIENT,
    "tls_verify": PERMANENT,
    "tls_handshake": PERMANENT,
    "invalid": PERMANENT,
}


def classify(
    error_or_status: BaseException | int | str,
    code: str = "",
    *,
    role: str | None = None,
) -> str:
    if isinstance(error_or_status, KairoAPIError):
        return classify_status(
            error_or_status.status,
            error_or_status.code,
            role=role or error_or_status.role,
        )
    if isinstance(error_or_status, bool):
        raise TypeError("classify expects an exception, an HTTP status or a transport name")
    if isinstance(error_or_status, int):
        return classify_status(error_or_status, code, role=role or WORKER)
    if isinstance(error_or_status, str):
        try:
            return _TRANSPORT_CLASSES[error_or_status]
        except KeyError:
            raise ValueError(f"unknown transport failure {error_or_status!r}") from None
    if isinstance(error_or_status, BaseException):
        kind = transport_kind(error_or_status)
        return _TRANSPORT_CLASSES[kind] if kind is not None else PERMANENT
    raise TypeError("classify expects an exception, an HTTP status or a transport name")
