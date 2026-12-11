from __future__ import annotations

import http.client
import json
import os
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from email.message import Message
from pathlib import Path
from typing import Any

from . import _http, errors

DEFAULT_API_URL = "https://127.0.0.1:7474"
MAX_EVENTS_PAGE_SIZE = 1000
KAIRO_AUTHORIZATION_HEADER = "Kairo-Authorization"
SERVICE_AUTHORIZATION_HEADER = "Kairo-Service-Authorization"
DEFAULT_SERVICE_RETRY_SECONDS = 5.0


@dataclass(frozen=True)
class ServiceResponse:
    status: int
    headers: Message
    body: bytes

    def json(self) -> Any:
        return json.loads(self.body)


class TransientControllerError(RuntimeError):
    pass


class ControllerConfigurationError(RuntimeError):
    pass


@dataclass(frozen=True)
class CoordinationEvent:
    sequence: int
    event_type: str
    aggregate_type: str
    aggregate_id: str
    coordination_epoch: int | None
    payload: Mapping[str, Any]

    @classmethod
    def from_api(cls, raw: Mapping[str, Any]) -> CoordinationEvent:
        payload = raw.get("payload") or {}
        if not isinstance(payload, Mapping):
            raise TypeError("coordination event payload must be an object")
        epoch = raw.get("coordination_epoch")
        return cls(
            sequence=int(raw["sequence"]),
            event_type=str(raw["event_type"]),
            aggregate_type=str(raw["aggregate_type"]),
            aggregate_id=str(raw["aggregate_id"]),
            coordination_epoch=int(epoch) if epoch is not None else None,
            payload=payload,
        )


@dataclass(frozen=True)
class OperatorSettings:

    url: str
    token: str | None = field(default=None, repr=False)
    ca_file: Path | None = None


def _user_config_dir() -> Path | None:
    if os.name == "nt":
        appdata = os.environ.get("APPDATA")
        return Path(appdata) if appdata else None
    home = os.environ.get("HOME")
    if sys.platform == "darwin":
        return Path(home, "Library", "Application Support") if home else None
    xdg = os.environ.get("XDG_CONFIG_HOME")
    if xdg:
        return Path(xdg) if os.path.isabs(xdg) else None
    return Path(home, ".config") if home else None


def _read_token_file(path: Path, source: str) -> str:
    try:
        token = path.read_text(encoding="utf-8").strip()
    except OSError as error:
        raise RuntimeError(f"{source}: cannot read Kairo token file {path}: {error}") from error
    if not token:
        raise RuntimeError(f"{source}: Kairo token file {path} is empty")
    return token


def _resolve_token(token: str | None, token_file: str | Path | None) -> str | None:
    if token is not None:
        if not token.strip():
            raise ValueError("Kairo token must not be empty")
        return token.strip()
    if token_file is not None:
        return _read_token_file(Path(token_file), "token_file")
    if environment_token := os.environ.get("KAIRO_TOKEN", "").strip():
        return environment_token
    if environment_file := os.environ.get("KAIRO_TOKEN_FILE"):
        return _read_token_file(Path(environment_file), "KAIRO_TOKEN_FILE")
    config_dir = _user_config_dir()
    if config_dir is not None and (config_dir / "kairo" / "token").is_file():
        return _read_token_file(config_dir / "kairo" / "token", "<user config dir>/kairo/token")
    return None


def _require_ca_file(path: Path, source: str) -> Path:
    if not path.is_file():
        raise RuntimeError(f"{source}: Kairo CA file {path} does not exist")
    return path


def _resolve_ca_file(ca_file: str | Path | None) -> Path | None:
    if ca_file is not None:
        return _require_ca_file(Path(ca_file), "ca_file")
    if environment_file := os.environ.get("KAIRO_CA_FILE"):
        return _require_ca_file(Path(environment_file), "KAIRO_CA_FILE")
    config_dir = _user_config_dir()
    if config_dir is not None and (config_dir / "kairo" / "ca.pem").is_file():
        return config_dir / "kairo" / "ca.pem"
    return None


def resolve_operator_settings(
    api_url: str | None = None,
    token: str | None = None,
    token_file: str | Path | None = None,
    ca_file: str | Path | None = None,
) -> OperatorSettings:
    url = (api_url or os.environ.get("KAIRO_API") or DEFAULT_API_URL).rstrip("/")
    _http.check_api_url(url)
    resolved_token = _resolve_token(token, token_file)
    if resolved_token is not None:
        _http.require_token_transport(url)
    return OperatorSettings(url=url, token=resolved_token, ca_file=_resolve_ca_file(ca_file))


class KairoClient:

    def __init__(
        self,
        api_url: str | None = None,
        *,
        token: str | None = None,
        token_file: str | Path | None = None,
        ca_file: str | Path | None = None,
        timeout_seconds: float = 10.0,
    ) -> None:
        self.settings = resolve_operator_settings(api_url, token, token_file, ca_file)
        self.api_url = self.settings.url
        self.ca_file = self.settings.ca_file
        self._token = self.settings.token
        self.timeout_seconds = timeout_seconds
        self._opener = _http.build_opener(ca_file=self.ca_file)

    def whoami(self) -> dict[str, Any]:
        return self._request("GET", "/api/whoami")

    def project(self, name: str) -> dict[str, Any]:
        response = self._request("GET", f"/api/projects/{urllib.parse.quote(name, safe='')}")
        return _object(response, "project")

    def executions(
        self,
        project: str | None = None,
        state: str | None = None,
        *,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        query = _query(project=project, state=state, limit=_limit(limit))
        return _array(self._request("GET", f"/api/executions?{query}"), "executions")

    def attempts(
        self,
        project: str | None = None,
        execution_id: str | None = None,
        state: str | None = None,
        *,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        query = _query(
            project=project, execution_id=execution_id, state=state, limit=_limit(limit)
        )
        return _array(self._request("GET", f"/api/attempts?{query}"), "attempts")

    def all_executions(
        self,
        project: str | None = None,
        state: str | None = None,
        *,
        page_size: int = 1000,
    ) -> Iterator[dict[str, Any]]:
        return self._pages("/api/executions", "executions", page_size, project=project, state=state)

    def all_attempts(
        self,
        project: str | None = None,
        execution_id: str | None = None,
        state: str | None = None,
        *,
        page_size: int = 1000,
    ) -> Iterator[dict[str, Any]]:
        return self._pages(
            "/api/attempts",
            "attempts",
            page_size,
            project=project,
            execution_id=execution_id,
            state=state,
        )

    def _pages(
        self, path: str, key: str, page_size: int, **filters: str | None
    ) -> Iterator[dict[str, Any]]:
        page_size = _limit(page_size)
        after: str | None = None
        while True:
            query = _query(**filters, limit=page_size, after=after)
            response = self._request("GET", f"{path}?{query}")
            yield from _array(response, key)
            cursor = response.get("next")
            if not cursor:
                return
            if cursor == after:
                raise RuntimeError(f"Kairo {key} response did not advance the cursor")
            after = str(cursor)

    def events(
        self,
        project: str | None = None,
        after: int = 0,
        *,
        page_size: int = 1000,
    ) -> Iterator[CoordinationEvent]:
        page_size = min(_limit(page_size), MAX_EVENTS_PAGE_SIZE)
        cursor = int(after)
        while True:
            query = _query(project=project, after=cursor, limit=page_size)
            page = _array(self._request("GET", f"/api/events?{query}"), "events")
            if not page:
                return
            decoded = [CoordinationEvent.from_api(raw) for raw in page]
            highest = max(item.sequence for item in decoded)
            if highest <= cursor:
                raise RuntimeError("Kairo events response did not advance the cursor")
            yield from decoded
            if len(decoded) < page_size:
                return
            cursor = highest

    def attempt_log(
        self,
        attempt_id: str,
        stream: str = "stderr",
        offset: int = 0,
        limit: int | None = None,
    ) -> tuple[bytes, int, int]:
        if stream not in ("stdout", "stderr"):
            raise ValueError(f"stream must be 'stdout' or 'stderr', not {stream!r}")
        if int(offset) < 0 or (limit is not None and int(limit) < 0):
            raise ValueError("offset and limit must not be negative")
        query = _query(
            stream=stream, offset=int(offset), limit=None if limit is None else int(limit)
        )
        path = f"/api/attempts/{urllib.parse.quote(attempt_id, safe='')}/log?{query}"
        data, headers = self._call(
            lambda url, token: _http.request_bytes(
                self._opener, "GET", url, token, self.timeout_seconds, role=errors.OPERATOR
            ),
            path,
        )
        try:
            next_offset = int(headers["Kairo-Log-Next-Offset"])
            size = int(headers["Kairo-Log-Size"])
        except (KeyError, TypeError, ValueError) as error:
            raise RuntimeError("Kairo log response lacks valid Kairo-Log-* headers") from error
        return data, next_offset, size

    def service_url(self, project: str, name: str, port: int, path: str = "") -> str:
        number = int(port)
        if not 1 <= number <= 65535:
            raise ValueError(f"{port!r} is no port")
        return (
            f"{self.api_url}/api/services/{urllib.parse.quote(project, safe='')}/"
            f"{urllib.parse.quote(name, safe='')}/{number}/{path.lstrip('/')}"
        )

    def service_headers(self) -> dict[str, str]:
        return {KAIRO_AUTHORIZATION_HEADER: f"Bearer {self._require_token()}"}

    def ssl_context(self) -> ssl.SSLContext:
        return _http.ssl_context(ca_file=self.ca_file)

    def service_request(
        self,
        method: str,
        project: str,
        name: str,
        port: int,
        path: str = "",
        *,
        body: bytes | None = None,
        headers: Mapping[str, str] | None = None,
        timeout: float | None = None,
        wait: float = 0.0,
    ) -> ServiceResponse:
        url = self.service_url(project, name, port, path)
        _http.require_token_transport(url)
        sent = {**(headers or {}), **self.service_headers()}
        deadline = time.monotonic() + max(0.0, float(wait))
        while True:
            request = urllib.request.Request(url, data=body, headers=sent, method=method)
            try:
                with self._opener.open(
                    request, timeout=self.timeout_seconds if timeout is None else timeout
                ) as response:
                    return ServiceResponse(response.status, response.headers, response.read())
            except urllib.error.HTTPError as error:
                try:
                    payload = error.read()
                except OSError:
                    payload = b""
                unavailable = errors.service_unavailable(error.code, payload, error.headers)
                if unavailable is None:
                    return ServiceResponse(error.code, error.headers, payload)
                left = deadline - time.monotonic()
                if left <= 0:
                    raise unavailable from error
                pause = unavailable.retry_after
                time.sleep(min(left, DEFAULT_SERVICE_RETRY_SECONDS if pause is None else pause))
            except urllib.error.URLError as error:
                raise self._transport_error(error.reason) from error
            except (OSError, http.client.HTTPException) as error:
                raise self._transport_error(error) from error

    def _request(
        self, method: str, path: str, body: Mapping[str, Any] | None = None
    ) -> dict[str, Any]:
        return self._call(
            lambda url, token: _http.request_json(
                self._opener,
                method,
                url,
                token,
                body,
                self.timeout_seconds,
                role=errors.OPERATOR,
            ),
            path,
        )

    def _require_token(self) -> str:
        if self._token is None:
            raise ControllerConfigurationError(
                "no Kairo API token: pass token or token_file, set KAIRO_TOKEN or "
                "KAIRO_TOKEN_FILE, or provide <user config dir>/kairo/token"
            )
        return self._token

    def _call[T](self, send: Callable[[str, str], T], path: str) -> T:
        token = self._require_token()
        try:
            return send(self.api_url + path, token)
        except urllib.error.URLError as error:
            raise self._transport_error(error.reason) from error
        except (OSError, http.client.HTTPException) as error:
            raise self._transport_error(error) from error

    def _transport_error(self, reason: object) -> RuntimeError:
        if isinstance(reason, BaseException) and errors.classify(reason) == errors.TRANSIENT:
            return TransientControllerError(f"Kairo API transport failed: {reason}")
        if isinstance(reason, ssl.SSLError):
            trust = f"CA file {self.ca_file}" if self.ca_file else "the system CA roots"
            return ControllerConfigurationError(
                f"TLS to the Kairo API at {self.api_url} failed, trusting {trust}: "
                f"{reason}"
            )
        return ControllerConfigurationError(f"Kairo API request to {self.api_url} failed: {reason}")


def _limit(value: int) -> int:
    value = int(value)
    if value <= 0:
        raise ValueError("limit must be positive")
    return value


def _query(**params: Any) -> str:
    return urllib.parse.urlencode({key: value for key, value in params.items() if value is not None})


def _array(response: Mapping[str, Any], key: str) -> list[dict[str, Any]]:
    value = response.get(key)
    if value is None:
        return []
    if not isinstance(value, list):
        raise TypeError(f"Kairo {key} response must contain an array")
    return value


def _object(response: Mapping[str, Any], key: str) -> dict[str, Any]:
    value = response.get(key)
    if not isinstance(value, dict):
        raise TypeError(f"Kairo {key} response must contain an object")
    return value
