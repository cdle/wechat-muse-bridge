"""Loopback-only JSON HTTP server for health checks and proactive pushes."""

from __future__ import annotations

import asyncio
import contextlib
import ipaddress
import json
import logging
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Dict, Mapping, Optional, Tuple

import httpx

from .ilink_client import (
    ContextTokenError,
    IlinkError,
    IlinkHttpError,
    MediaError,
)
from .text import FileNotAllowed

log = logging.getLogger(__name__)

MAX_HEADER_BYTES = 16 * 1024
MAX_BODY_BYTES = 64 * 1024


class HTTPRequestError(Exception):
    def __init__(self, status: int, code: str) -> None:
        super().__init__(code)
        self.status = status
        self.code = code


@dataclass(frozen=True)
class HTTPRequest:
    method: str
    path: str
    headers: Mapping[str, str]
    body: bytes


PushHandler = Callable[..., Awaitable[Mapping[str, Any]]]
HealthHandler = Callable[[], Mapping[str, Any]]


class PushServer:
    def __init__(
        self,
        *,
        host: str,
        port: int,
        health_handler: HealthHandler,
        push_handler: PushHandler,
    ) -> None:
        self._host = self._loopback_host(host)
        self._requested_port = port
        self._health_handler = health_handler
        self._push_handler = push_handler
        self._server: Optional[asyncio.AbstractServer] = None
        self.port: Optional[int] = None

    @staticmethod
    def _loopback_host(host: str) -> str:
        if host == "localhost":
            return "127.0.0.1"
        try:
            address = ipaddress.ip_address(host)
        except ValueError as exc:
            raise ValueError("push server host must be a loopback address") from exc
        if not address.is_loopback:
            raise ValueError("push server host must be a loopback address")
        return str(address)

    async def start(self) -> None:
        if self._server is not None:
            return
        self._server = await asyncio.start_server(
            self._handle_connection,
            host=self._host,
            port=self._requested_port,
            limit=MAX_HEADER_BYTES,
        )
        sockets = self._server.sockets or []
        if sockets:
            self.port = int(sockets[0].getsockname()[1])

    async def stop(self) -> None:
        if self._server is None:
            return
        self._server.close()
        with contextlib.suppress(Exception):
            await self._server.wait_closed()
        self._server = None

    async def _read_request(
        self,
        reader: asyncio.StreamReader,
    ) -> HTTPRequest:
        try:
            header_block = await asyncio.wait_for(
                reader.readuntil(b"\r\n\r\n"),
                timeout=10.0,
            )
        except (asyncio.IncompleteReadError, asyncio.LimitOverrunError, asyncio.TimeoutError) as exc:
            raise HTTPRequestError(400, "invalid_http_request") from exc
        lines = header_block.decode("latin-1").split("\r\n")
        request_line = lines[0].split(" ")
        if len(request_line) != 3:
            raise HTTPRequestError(400, "invalid_request_line")
        method, target, _ = request_line
        headers: Dict[str, str] = {}
        for line in lines[1:]:
            if not line:
                continue
            if ":" not in line:
                raise HTTPRequestError(400, "invalid_header")
            name, value = line.split(":", 1)
            lowered = name.strip().lower()
            if not lowered:
                raise HTTPRequestError(400, "invalid_header")
            headers[lowered] = value.strip()
        if "transfer-encoding" in headers:
            raise HTTPRequestError(400, "chunked_body_not_supported")
        length_raw = headers.get("content-length", "0")
        if not length_raw.isdigit():
            raise HTTPRequestError(400, "invalid_content_length")
        length = int(length_raw)
        if length > MAX_BODY_BYTES:
            raise HTTPRequestError(413, "body_too_large")
        body = b""
        if length:
            try:
                body = await asyncio.wait_for(reader.readexactly(length), timeout=10.0)
            except (asyncio.IncompleteReadError, asyncio.TimeoutError) as exc:
                raise HTTPRequestError(400, "incomplete_body") from exc
        path = target.split("?", 1)[0]
        return HTTPRequest(
            method=method.upper(),
            path=path,
            headers=headers,
            body=body,
        )

    async def _dispatch(self, request: HTTPRequest) -> Tuple[int, Mapping[str, Any]]:
        if request.path == "/health":
            if request.method != "GET":
                return 405, {"ok": False, "error": "method_not_allowed"}
            return 200, dict(self._health_handler())
        if request.path != "/push":
            return 404, {"ok": False, "error": "not_found"}
        if request.method != "POST":
            return 405, {"ok": False, "error": "method_not_allowed"}
        try:
            payload = json.loads(request.body.decode("utf-8"))
        except (UnicodeDecodeError, ValueError, RecursionError):
            return 400, {"ok": False, "error": "invalid_json"}
        if not isinstance(payload, dict):
            return 400, {"ok": False, "error": "invalid_json"}
        text = payload.get("text", "")
        file_path = payload.get("file")
        owner_id = payload.get("owner_id")
        media_kind = payload.get("media_kind", "auto")
        if not isinstance(text, str):
            return 400, {"ok": False, "error": "text_must_be_string"}
        if file_path is not None and not isinstance(file_path, str):
            return 400, {"ok": False, "error": "file_must_be_string"}
        if owner_id is not None and not isinstance(owner_id, str):
            return 400, {"ok": False, "error": "owner_id_must_be_string"}
        if not isinstance(media_kind, str) or media_kind not in {"auto", "image", "video", "file"}:
            return 400, {"ok": False, "error": "invalid_media_kind"}
        if not text.strip() and not (file_path and file_path.strip()):
            return 400, {"ok": False, "error": "empty_push"}
        try:
            result = await self._push_handler(
                text=text,
                file_path=file_path or None,
                owner_id=owner_id or None,
                media_kind=media_kind,
            )
        except ContextTokenError as exc:
            return 409, {"ok": False, "error": exc.reason}
        except FileNotAllowed:
            return 400, {"ok": False, "error": "file_not_allowed"}
        except MediaError as exc:
            return 502, {"ok": False, "error": "media_error", "detail": str(exc)}
        except ValueError:
            return 400, {"ok": False, "error": "invalid_request"}
        except (IlinkHttpError, IlinkError, httpx.HTTPError, OSError):
            return 502, {"ok": False, "error": "delivery_failed_or_unknown"}
        if not isinstance(result, dict):
            return 502, {"ok": False, "error": "invalid_backend_result"}
        return 200, result

    @staticmethod
    def _response_bytes(status: int, payload: Mapping[str, Any]) -> bytes:
        reason = {
            200: "OK",
            400: "Bad Request",
            404: "Not Found",
            405: "Method Not Allowed",
            409: "Conflict",
            413: "Payload Too Large",
            500: "Internal Server Error",
            502: "Bad Gateway",
        }.get(status, "Error")
        body = json.dumps(
            payload, ensure_ascii=False, separators=(",", ":")
        ).encode("utf-8")
        headers = (
            f"HTTP/1.1 {status} {reason}\r\n"
            "Content-Type: application/json; charset=utf-8\r\n"
            f"Content-Length: {len(body)}\r\n"
            "Cache-Control: no-store\r\n"
            "X-Content-Type-Options: nosniff\r\n"
            "Connection: close\r\n"
            "\r\n"
        ).encode("ascii")
        return headers + body

    async def _handle_connection(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        try:
            request = await self._read_request(reader)
            status, payload = await self._dispatch(request)
        except HTTPRequestError as exc:
            status, payload = exc.status, {"ok": False, "error": exc.code}
        except Exception as exc:
            log.warning("push server request failed (%s)", type(exc).__name__)
            status, payload = 500, {"ok": False, "error": "internal_error"}
        try:
            writer.write(self._response_bytes(status, payload))
            await writer.drain()
        except (ConnectionError, OSError):
            pass
        finally:
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()

