from __future__ import annotations

import http.client
import io
import ipaddress
import json
import os
import selectors
import ssl
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from email.message import Message
from pathlib import Path
from typing import Any

from . import errors

_IDLE_SECONDS = 15.0
_IDLE_PER_HOST = 4
_IDEMPOTENT = frozenset({"GET", "HEAD", "OPTIONS", "PUT", "DELETE"})
_STALE = (
    ConnectionResetError,
    ConnectionAbortedError,
    BrokenPipeError,
    http.client.RemoteDisconnected,
    ssl.SSLEOFError,
    ssl.SSLZeroReturnError,
)


def _closed_by_peer(sock) -> bool:
    try:
        with selectors.DefaultSelector() as selector:
            selector.register(sock, selectors.EVENT_READ)
            return bool(selector.select(0))
    except (OSError, ValueError):
        return True


class _Response:

    def __init__(self, opener: "KeepAliveOpener", key: tuple, conn: http.client.HTTPConnection, response: http.client.HTTPResponse) -> None:
        self._opener, self._key, self._conn, self._response = opener, key, conn, response
        self.status = response.status
        self.reason = response.reason
        self.headers = response.msg

    def getcode(self) -> int:
        return self.status

    def read(self, amount: int | None = None) -> bytes:
        return self._response.read(amount)

    def close(self) -> None:
        conn, self._conn = self._conn, None
        if conn is None:
            return
        if self._response.isclosed() and not self._response.will_close:
            self._opener._release(self._key, conn)
            return
        self._response.close()
        conn.close()

    def __enter__(self) -> "_Response":
        return self

    def __exit__(self, *_exc) -> None:
        self.close()


class KeepAliveOpener:

    def __init__(self, context: ssl.SSLContext) -> None:
        self._context = context
        self._lock = threading.Lock()
        self._idle: dict[tuple, list[tuple[http.client.HTTPConnection, float]]] = {}
        self._pid = os.getpid()

    def _connection(self, key: tuple, timeout: float | None) -> tuple[http.client.HTTPConnection, bool]:
        if os.getpid() != self._pid:
            self._pid, self._lock, self._idle = os.getpid(), threading.Lock(), {}
        now = time.monotonic()
        while True:
            with self._lock:
                idle = self._idle.get(key)
                conn, since = idle.pop() if idle else (None, 0.0)
            if conn is None:
                break
            sock = conn.sock
            if sock is None or now - since > _IDLE_SECONDS or _closed_by_peer(sock):
                conn.close()
                continue
            conn.timeout = timeout
            sock.settimeout(timeout)
            return conn, True
        scheme, host, port = key
        if scheme == "https":
            return http.client.HTTPSConnection(host, port, timeout=timeout, context=self._context), False
        return http.client.HTTPConnection(host, port, timeout=timeout), False

    def _release(self, key: tuple, conn: http.client.HTTPConnection) -> None:
        if os.getpid() != self._pid:
            return
        with self._lock:
            idle = self._idle.setdefault(key, [])
            if len(idle) < _IDLE_PER_HOST:
                idle.append((conn, time.monotonic()))
                return
        conn.close()

    def open(self, request: urllib.request.Request | str, data: bytes | None = None, timeout: float | None = None) -> _Response:
        if isinstance(request, str):
            request = urllib.request.Request(request, data=data)
        parts = urllib.parse.urlsplit(request.full_url)
        scheme = parts.scheme.lower()
        if scheme not in ("http", "https"):
            raise urllib.error.URLError(f"unknown url type: {scheme}")
        key = (scheme, parts.hostname, parts.port)
        target = (parts.path or "/") + (f"?{parts.query}" if parts.query else "")
        headers = {name.title(): value for name, value in request.header_items()}
        if request.data is not None and not any(k.lower() == "content-type" for k in headers):
            headers["Content-Type"] = "application/x-www-form-urlencoded"
        method = request.get_method()
        conn, reused = self._connection(key, timeout)
        while True:
            try:
                try:
                    conn.request(method, target, body=request.data, headers=headers)
                except OSError as error:
                    raise urllib.error.URLError(error) from error
                response = conn.getresponse()
                break
            except (urllib.error.URLError, *_STALE) as error:
                conn.close()
                stale = error.reason if isinstance(error, urllib.error.URLError) else error
                if not reused or method not in _IDEMPOTENT or not isinstance(stale, _STALE):
                    raise
                conn, reused = self._connection(key, timeout)
            except BaseException:
                conn.close()
                raise
        result = _Response(self, key, conn, response)
        if 200 <= response.status < 300:
            return result
        try:
            body = response.read()
        finally:
            result.close()
        raise urllib.error.HTTPError(request.full_url, response.status, response.reason, response.msg, io.BytesIO(body))


def is_loopback(host: str | None) -> bool:
    if not host:
        return False
    if host.startswith("[") and host.endswith("]"):
        host = host[1:-1]
    if host.lower() == "localhost":
        return True
    if "%" in host:
        return False
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        return False
    if isinstance(address, ipaddress.IPv6Address) and address.ipv4_mapped:
        address = address.ipv4_mapped
    return address.is_loopback


def check_api_url(url: str) -> urllib.parse.SplitResult:
    parts = urllib.parse.urlsplit(url)
    host = parts.netloc.rpartition("@")[2]
    shown = f"{parts.scheme}://{host}{parts.path}" if "@" in parts.netloc else url
    try:
        hostname, _port = parts.hostname, parts.port
    except ValueError:
        hostname = None
    if parts.scheme.lower() not in ("http", "https") or not hostname:
        raise ValueError(f"invalid Kairo API URL {shown!r}: want https://HOST:PORT")
    if "@" in parts.netloc:
        raise ValueError(
            f"Kairo API URL {shown!r} must not carry user:password; pass the token separately"
        )
    return parts


def require_token_transport(url: str) -> None:
    parts = check_api_url(url)
    if parts.scheme.lower() == "https":
        return
    if not is_loopback(parts.hostname):
        raise ValueError(
            f"refusing to send a token over plain http to {parts.netloc}: use https"
        )


def ssl_context(
    *, ca_der: bytes | None = None, ca_file: str | Path | None = None
) -> ssl.SSLContext:
    if ca_der is not None and ca_file is not None:
        raise ValueError("pass ca_der or ca_file, not both")
    if ca_der is not None:
        context = ssl.create_default_context(cadata=ca_der)
    elif ca_file is not None:
        context = ssl.create_default_context(cafile=str(ca_file))
    else:
        context = ssl.create_default_context()
    context.minimum_version = ssl.TLSVersion.TLSv1_3
    return context


def build_opener(
    *, ca_der: bytes | None = None, ca_file: str | Path | None = None
) -> KeepAliveOpener:
    return KeepAliveOpener(ssl_context(ca_der=ca_der, ca_file=ca_file))


def request_json(
    opener: KeepAliveOpener,
    method: str,
    url: str,
    token: str,
    body: Any,
    timeout: float,
    *,
    role: str = errors.OPERATOR,
) -> dict[str, Any]:
    data = None
    headers = {"Accept": "application/json"}
    if body is not None:
        data = json.dumps(body, separators=(",", ":")).encode("utf-8")
        headers["Content-Type"] = "application/json"
    payload, _headers = _send(opener, method, url, token, data, headers, timeout, role)
    if not payload:
        return {}
    decoded = json.loads(payload)
    if not isinstance(decoded, dict):
        raise RuntimeError("Kairo API response must be a JSON object")
    return decoded


def request_bytes(
    opener: KeepAliveOpener,
    method: str,
    url: str,
    token: str,
    timeout: float,
    *,
    role: str = errors.OPERATOR,
) -> tuple[bytes, Message]:
    return _send(opener, method, url, token, None, {}, timeout, role)


def _send(
    opener: KeepAliveOpener,
    method: str,
    url: str,
    token: str,
    data: bytes | None,
    headers: dict[str, str],
    timeout: float,
    role: str,
) -> tuple[bytes, Message]:
    require_token_transport(url)
    headers = {**headers, "Authorization": f"Bearer {token}"}
    for header, env in (
        ("X-Kairo-Reason", "KAIRO_REASON"),
        ("X-Kairo-Session", "KAIRO_SESSION"),
        ("X-Kairo-Harness", "KAIRO_HARNESS"),
        ("X-Kairo-Model", "KAIRO_MODEL"),
        ("X-Kairo-Effort", "KAIRO_EFFORT"),
    ):
        value = os.environ.get(env, "").strip()
        if value and header not in headers:
            headers[header] = value
    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with opener.open(request, timeout=timeout) as response:
            return response.read(), response.headers
    except urllib.error.HTTPError as error:
        try:
            detail = error.read()
        except OSError:
            detail = b""
        raise errors.api_error(error.code, detail, role=role) from error
