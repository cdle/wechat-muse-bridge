"""Authenticated Streamable HTTP MCP endpoint for direct Muse sends."""

from __future__ import annotations

import asyncio
import contextlib
import hmac
import json
import logging
import time
from collections import deque
from dataclasses import dataclass
from typing import Any, Callable, Deque, Dict, Mapping, Optional, Tuple

from . import __version__
from .mcp_batches import (
    MAX_BATCH_KEY_CHARS,
    McpBatchService,
    validate_batch_key,
    validate_batch_max_wait_seconds,
    validate_batch_quiet_seconds,
)
from .mcp_delivery import (
    MAX_IDEMPOTENCY_KEY_CHARS,
    McpDeliveryError,
    McpIdempotencyConflict,
    McpQueueFull,
    normalize_session_id,
)

log = logging.getLogger(__name__)

MCP_PATH = "/mcp"
LATEST_PROTOCOL_VERSION = "2025-11-25"
SUPPORTED_PROTOCOL_VERSIONS = (
    "2024-11-05",
    "2025-03-26",
    "2025-06-18",
    "2025-11-25",
)
MAX_HEADER_BYTES = 16 * 1024
IO_TIMEOUT_S = 10.0

HealthHandler = Callable[[], Mapping[str, Any]]

MCP_HEALTH_KEYS = frozenset(
    {
        "ok",
        "wechat_logged_in",
        "muse_connected",
        "muse_status",
        "muse_backend",
        "muse_backend_degraded",
        "muse_auth_state",
        "muse_chat_channel",
        "muse_chat_channel_reason",
        "muse_last_failure_stage",
        "muse_last_failure_status",
        "muse_next_retry_s",
        "muse_chat_fallback",
        "muse_chat_fallback_active",
        "muse_chat_fallback_degraded",
        "muse_chat_fallback_auth_state",
        "muse_chat_fallback_last_keepalive_at",
        "muse_chat_fallback_retry_delay_s",
        "muse_chat_fallback_session",
        "muse_chat_primary_status",
        "muse_chat_primary_degraded",
        "muse_chat_primary_last_failure_stage",
        "muse_chat_primary_last_failure_status",
        "muse_chat_primary_next_retry_s",
        "muse_chat_fallback_status",
        "muse_chat_fallback_last_failure_stage",
        "muse_chat_fallback_last_failure_status",
        "muse_chat_fallback_next_retry_s",
        "muse_media_fallback",
        "muse_media_fallback_degraded",
        "muse_media_fallback_auth_state",
        "muse_media_fallback_last_keepalive_at",
        "muse_media_fallback_retry_delay_s",
        "muse_media_fallback_session",
        "degraded",
        "last_safe_error",
        "queue_pending",
        "queue_pending_limit",
        "queue_pending_remaining",
        "queue_backpressure",
        "queue_ambiguous",
        "queue_ambiguous_limit",
        "typing_pending",
        "outbound_queue",
        "outbound_queue_limit",
        "outbound_queue_remaining",
        "outbound_in_flight",
        "outbound_ambiguous",
        "outbound_seen_limit",
        "mcp_delivery_queued",
        "mcp_delivery_sending",
        "mcp_delivery_delivered",
        "mcp_delivery_ambiguous",
        "mcp_delivery_limit",
        "mcp_delivery_remaining",
        "mcp_delivery_oldest_queued_age_s",
        "mcp_delivery_worker_running",
        "mcp_batches_pending",
        "mcp_batches_open",
        "mcp_batches_flushing",
        "mcp_batches_next_flush_at",
        "mcp_batches_limit",
        "mcp_batches_remaining",
        "mcp_batches_worker_running",
        "mcp_enabled",
        "mcp_server_enabled",
        "mcp_server_status",
    }
)


class _HttpError(Exception):
    def __init__(
        self,
        status: int,
        code: str,
        *,
        headers: Optional[Mapping[str, str]] = None,
    ) -> None:
        super().__init__(code)
        self.status = status
        self.code = code
        self.headers = dict(headers or {})


class _RpcError(Exception):
    def __init__(self, code: int, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


@dataclass(frozen=True)
class _RequestHead:
    method: str
    path: str
    headers: Mapping[str, str]


def _validate_token(token: str) -> str:
    if not isinstance(token, str) or not token:
        raise ValueError("MCP_TOKEN must be set before starting the MCP server")
    if len(token.encode("utf-8")) > 4096 or any(
        ord(character) < 0x21 or ord(character) > 0x7E
        for character in token
    ):
        raise ValueError("MCP_TOKEN contains invalid characters")
    return token


def _session_suffix(session_id: Any) -> str:
    try:
        normalized = normalize_session_id(session_id)
    except ValueError:
        return "invalid"
    return normalized[-6:]


class McpServer:
    """Small stateless MCP server implementing the JSON response transport."""

    def __init__(
        self,
        *,
        host: str,
        port: int,
        token: str,
        batches: McpBatchService,
        health_handler: HealthHandler,
        default_session_id: str,
        max_body_bytes: int,
        max_text_chars: int,
        max_concurrency: int,
        rate_limit_per_minute: int,
        request_timeout_s: float,
    ) -> None:
        if not 0 <= port <= 65535:
            raise ValueError("MCP port must be between 0 and 65535")
        if max_body_bytes < 1 or max_text_chars < 1:
            raise ValueError("MCP body and text limits must be positive")
        if max_concurrency < 1 or rate_limit_per_minute < 1:
            raise ValueError("MCP concurrency and rate limits must be positive")
        if request_timeout_s <= 0:
            raise ValueError("MCP request timeout must be positive")
        self._host = host
        self._requested_port = port
        self._token = _validate_token(token)
        self._batches = batches
        self._health_handler = health_handler
        self._default_session_id = default_session_id
        self._max_body_bytes = max_body_bytes
        self._max_text_chars = max_text_chars
        self._max_concurrency = max_concurrency
        self._rate_limit_per_minute = rate_limit_per_minute
        self._request_timeout_s = request_timeout_s
        self._server: Optional[asyncio.AbstractServer] = None
        self._client_tasks: set[asyncio.Task] = set()
        self._rate_window: Deque[float] = deque()
        self._active_requests = 0
        self.port: Optional[int] = None

    @property
    def running(self) -> bool:
        return self._server is not None

    async def start(self) -> None:
        if self._server is not None:
            return
        self._server = await asyncio.start_server(
            self._accept,
            host=self._host,
            port=self._requested_port,
            limit=MAX_HEADER_BYTES + 1024,
        )
        sockets = self._server.sockets or []
        if sockets:
            self.port = int(sockets[0].getsockname()[1])

    async def stop(self) -> None:
        server = self._server
        self._server = None
        if server is None:
            return
        server.close()
        tasks = [task for task in self._client_tasks if not task.done()]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        with contextlib.suppress(Exception):
            await server.wait_closed()
        self.port = None

    async def _accept(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        task = asyncio.current_task()
        if task is not None:
            self._client_tasks.add(task)
        try:
            await self._handle_connection(reader, writer)
        except asyncio.CancelledError:
            raise
        finally:
            if task is not None:
                self._client_tasks.discard(task)
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()

    async def _read_head(
        self,
        reader: asyncio.StreamReader,
    ) -> _RequestHead:
        try:
            header_block = await asyncio.wait_for(
                reader.readuntil(b"\r\n\r\n"),
                timeout=IO_TIMEOUT_S,
            )
        except asyncio.LimitOverrunError as exc:
            raise _HttpError(431, "request_headers_too_large") from exc
        except (
            asyncio.IncompleteReadError,
            asyncio.TimeoutError,
        ) as exc:
            raise _HttpError(400, "invalid_http_request") from exc
        if len(header_block) > MAX_HEADER_BYTES:
            raise _HttpError(431, "request_headers_too_large")
        lines = header_block[:-4].decode("latin-1").split("\r\n")
        request_line = lines[0].split(" ")
        if len(request_line) != 3:
            raise _HttpError(400, "invalid_request_line")
        method, target, _ = request_line
        headers: Dict[str, str] = {}
        for line in lines[1:]:
            if not line:
                continue
            if ":" not in line:
                raise _HttpError(400, "invalid_header")
            name, value = line.split(":", 1)
            lowered = name.strip().lower()
            if not lowered:
                raise _HttpError(400, "invalid_header")
            if lowered in headers and lowered in {
                "authorization",
                "content-length",
                "content-type",
                "transfer-encoding",
            }:
                raise _HttpError(400, "duplicate_header")
            headers[lowered] = value.strip()
        path = target.split("?", 1)[0]
        return _RequestHead(
            method=method.upper(),
            path=path,
            headers=headers,
        )

    def _authorized(self, headers: Mapping[str, str]) -> bool:
        authorization = headers.get("authorization")
        if not isinstance(authorization, str):
            return False
        parts = authorization.split(None, 1)
        if len(parts) != 2 or parts[0].lower() != "bearer":
            return False
        supplied = parts[1].strip()
        return hmac.compare_digest(
            supplied.encode("utf-8", errors="ignore"),
            self._token.encode("utf-8"),
        )

    def _admit(self) -> Optional[Tuple[int, str]]:
        now = time.monotonic()
        while (
            self._rate_window
            and now - self._rate_window[0] >= 60.0
        ):
            self._rate_window.popleft()
        if len(self._rate_window) >= self._rate_limit_per_minute:
            return 429, "rate_limited"
        if self._active_requests >= self._max_concurrency:
            return 429, "too_many_concurrent_requests"
        self._rate_window.append(now)
        self._active_requests += 1
        return None

    def _release(self) -> None:
        if self._active_requests > 0:
            self._active_requests -= 1

    async def _read_body(self, head: _RequestHead, reader: asyncio.StreamReader) -> bytes:
        if "transfer-encoding" in head.headers:
            raise _HttpError(501, "chunked_body_not_supported")
        length_raw = head.headers.get("content-length", "0")
        if not length_raw.isdigit():
            raise _HttpError(400, "invalid_content_length")
        length = int(length_raw)
        if length > self._max_body_bytes:
            raise _HttpError(413, "request_body_too_large")
        if length == 0:
            return b""
        try:
            return await asyncio.wait_for(
                reader.readexactly(length),
                timeout=IO_TIMEOUT_S,
            )
        except (
            asyncio.IncompleteReadError,
            asyncio.TimeoutError,
        ) as exc:
            raise _HttpError(400, "incomplete_request_body") from exc

    @staticmethod
    def _reason(status: int) -> str:
        return {
            200: "OK",
            202: "Accepted",
            400: "Bad Request",
            401: "Unauthorized",
            404: "Not Found",
            405: "Method Not Allowed",
            406: "Not Acceptable",
            413: "Payload Too Large",
            415: "Unsupported Media Type",
            429: "Too Many Requests",
            431: "Request Header Fields Too Large",
            500: "Internal Server Error",
            501: "Not Implemented",
            504: "Gateway Timeout",
        }.get(status, "Error")

    @classmethod
    def _response_bytes(
        cls,
        status: int,
        payload: Optional[Mapping[str, Any]],
        *,
        headers: Optional[Mapping[str, str]] = None,
    ) -> bytes:
        body = (
            json.dumps(
                payload,
                ensure_ascii=False,
                separators=(",", ":"),
            ).encode("utf-8")
            if payload is not None
            else b""
        )
        response_headers = {
            "Cache-Control": "no-store",
            "X-Content-Type-Options": "nosniff",
            "Connection": "close",
        }
        if payload is not None:
            response_headers["Content-Type"] = (
                "application/json; charset=utf-8"
            )
        response_headers["Content-Length"] = str(len(body))
        if headers:
            response_headers.update(headers)
        head = [f"HTTP/1.1 {status} {cls._reason(status)}"]
        head.extend(
            f"{name}: {value}"
            for name, value in response_headers.items()
        )
        return ("\r\n".join(head) + "\r\n\r\n").encode("ascii") + body

    async def _write_response(
        self,
        writer: asyncio.StreamWriter,
        status: int,
        payload: Optional[Mapping[str, Any]],
        *,
        headers: Optional[Mapping[str, str]] = None,
    ) -> None:
        writer.write(
            self._response_bytes(status, payload, headers=headers)
        )
        await writer.drain()

    async def _handle_connection(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        admitted = False
        try:
            head = await self._read_head(reader)
            if head.path != MCP_PATH:
                await self._write_response(
                    writer,
                    404,
                    {"error": "not_found"},
                )
                return
            if not self._authorized(head.headers):
                await self._write_response(
                    writer,
                    401,
                    {"error": "unauthorized"},
                    headers={"WWW-Authenticate": "Bearer"},
                )
                return
            if head.method != "POST":
                await self._write_response(
                    writer,
                    405,
                    {"error": "method_not_allowed"},
                    headers={"Allow": "POST"},
                )
                return
            content_type = head.headers.get("content-type", "")
            media_type = content_type.split(";", 1)[0].strip().lower()
            if media_type != "application/json":
                raise _HttpError(415, "content_type_must_be_application_json")
            accept = head.headers.get("accept", "")
            if (
                accept
                and "*/*" not in accept
                and "application/json" not in accept.lower()
            ):
                raise _HttpError(406, "accept_must_allow_application_json")
            protocol_version = head.headers.get("mcp-protocol-version")
            if (
                protocol_version
                and protocol_version not in SUPPORTED_PROTOCOL_VERSIONS
            ):
                raise _HttpError(400, "unsupported_mcp_protocol_version")
            admission_error = self._admit()
            if admission_error is not None:
                status, code = admission_error
                await self._write_response(
                    writer,
                    status,
                    {"error": code},
                    headers={"Retry-After": "1"},
                )
                return
            admitted = True
            body = await self._read_body(head, reader)
            try:
                message = json.loads(body.decode("utf-8"))
            except (
                UnicodeDecodeError,
                ValueError,
                RecursionError,
            ):
                await self._write_response(
                    writer,
                    400,
                    self._rpc_error(None, -32700, "Parse error"),
                )
                return
            try:
                response = await asyncio.wait_for(
                    self._process_message(message),
                    timeout=self._request_timeout_s + 1.0,
                )
            except asyncio.TimeoutError:
                await self._write_response(
                    writer,
                    504,
                    self._rpc_error(None, -32603, "Request timed out"),
                )
                return
            if response is None:
                await self._write_response(writer, 202, None)
            else:
                await self._write_response(writer, 200, response)
        except _HttpError as exc:
            await self._write_response(
                writer,
                exc.status,
                {"error": exc.code},
                headers=exc.headers,
            )
        except (ConnectionError, OSError):
            pass
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.warning(
                "MCP request failed (error=%s)",
                type(exc).__name__,
            )
            with contextlib.suppress(ConnectionError, OSError):
                await self._write_response(
                    writer,
                    500,
                    {"error": "internal_error"},
                )
        finally:
            if admitted:
                self._release()

    @staticmethod
    def _rpc_error(
        request_id: Any,
        code: int,
        message: str,
    ) -> Dict[str, Any]:
        return {
            "jsonrpc": "2.0",
            "id": request_id,
            "error": {"code": code, "message": message},
        }

    @staticmethod
    def _rpc_result(request_id: Any, result: Mapping[str, Any]) -> Dict[str, Any]:
        return {
            "jsonrpc": "2.0",
            "id": request_id,
            "result": dict(result),
        }

    async def _process_message(self, message: Any) -> Optional[Dict[str, Any]]:
        if not isinstance(message, dict):
            return self._rpc_error(
                None,
                -32600,
                "Invalid Request",
            )
        if message.get("jsonrpc") != "2.0":
            return self._rpc_error(
                message.get("id"),
                -32600,
                "Invalid Request",
            )
        method = message.get("method")
        if not isinstance(method, str) or not method:
            return self._rpc_error(
                message.get("id"),
                -32600,
                "Invalid Request",
            )
        has_id = "id" in message
        if not has_id:
            return None
        request_id = message.get("id")
        if (
            isinstance(request_id, bool)
            or not isinstance(request_id, (str, int))
        ):
            return self._rpc_error(None, -32600, "Invalid Request")
        params = message.get("params", {})
        if params is None:
            params = {}
        if not isinstance(params, dict):
            return self._rpc_error(
                request_id,
                -32602,
                "Invalid params",
            )
        try:
            if method == "initialize":
                requested = params.get("protocolVersion")
                negotiated = (
                    requested
                    if requested in SUPPORTED_PROTOCOL_VERSIONS
                    else LATEST_PROTOCOL_VERSION
                )
                return self._rpc_result(
                    request_id,
                    {
                        "protocolVersion": negotiated,
                        "capabilities": {"tools": {"listChanged": False}},
                        "serverInfo": {
                            "name": "wechat-muse-bridge",
                            "version": __version__,
                        },
                        "instructions": (
                            "Use send_message to send directly to a Muse "
                            "session. The default session is shared with "
                            "WeChat; replies to that session may be forwarded "
                            "to WeChat. Pass idempotency_key to make retries safe. "
                            "Use batch_quiet_seconds for quiet-period accumulation "
                            "or set_batch_window to change a group's persistent "
                            "window; flush_batch sends a pending batch immediately."
                        ),
                    },
                )
            if method == "ping":
                return self._rpc_result(request_id, {})
            if method == "tools/list":
                return self._rpc_result(
                    request_id,
                    {"tools": self._tool_definitions()},
                )
            if method == "tools/call":
                result = await self._tools_call(params)
                return self._rpc_result(request_id, result)
            raise _RpcError(-32601, "Method not found")
        except _RpcError as exc:
            return self._rpc_error(
                request_id,
                exc.code,
                exc.message,
            )
        except Exception as exc:
            log.warning(
                "MCP JSON-RPC method failed (method=%s, error=%s)",
                method if method in {"initialize", "ping", "tools/list", "tools/call"} else "unknown",
                type(exc).__name__,
            )
            return self._rpc_error(
                request_id,
                -32603,
                "Internal error",
            )

    def _tool_definitions(self) -> list[Dict[str, Any]]:
        return [
            {
                "name": "send_message",
                "description": (
                    "Send a text message directly to a Muse session without "
                    "using WeChat. This returns after delivery acknowledgement "
                    "or a bounded wait, and does not wait for the assistant reply. "
                    "New batch groups start at 0 (immediate). A positive "
                    "batch_quiet_seconds configures and persists the group window; "
                    "omitting it uses the current group setting. Passing 0 makes "
                    "the group immediate and merges any pending batch with this message. "
                    "Reuse the same idempotency_key for safe retries."
                ),
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "text": {
                            "type": "string",
                            "minLength": 1,
                            "maxLength": self._max_text_chars,
                            "description": "Message text to send to Muse.",
                        },
                        "session_id": {
                            "type": "string",
                            "format": "uuid",
                            "description": (
                                "Target Muse session UUID. Omit to use the "
                                "bridge's default WeChat session."
                            ),
                        },
                        "idempotency_key": {
                            "type": "string",
                            "minLength": 1,
                            "maxLength": MAX_IDEMPOTENCY_KEY_CHARS,
                            "description": (
                                "Caller-generated stable key. Strongly "
                                "recommended so retries do not send twice."
                            ),
                        },
                        "batch_quiet_seconds": {
                            "type": "number",
                            "minimum": 0,
                            "maximum": 3600,
                            "description": (
                                "Omit to use the group's current setting (new "
                                "groups start at 0 and send immediately). Passing "
                                "a value updates and persists the group setting "
                                "before handling this message. Passing 0 sends "
                                "immediately and merges any pending messages with "
                                "this message into one send."
                            ),
                        },
                        "batch_key": {
                            "type": "string",
                            "maxLength": MAX_BATCH_KEY_CHARS,
                            "description": (
                                "Optional grouping key inside the target "
                                "session. Empty uses the session-wide batch."
                            ),
                        },
                        "batch_max_wait_seconds": {
                            "type": "number",
                            "minimum": 1,
                            "maximum": 86400,
                            "description": (
                                "Optional maximum age of a batch measured from "
                                "its first message. Defaults to 3 times the "
                                "quiet period, capped at 3600 seconds."
                            ),
                        },
                    },
                    "required": ["text"],
                    "additionalProperties": False,
                },
            },
            {
                "name": "set_batch_window",
                "description": (
                    "Change the persistent quiet-period window for a Muse "
                    "session and optional batch_key without sending a message. "
                    "Setting 0 immediately merges and sends any pending batch."
                ),
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "quiet_seconds": {
                            "type": "number",
                            "minimum": 0,
                            "maximum": 3600,
                            "description": (
                                "New persistent window: 0 means immediate; "
                                "1 through 3600 enables quiet-period batching."
                            ),
                        },
                        "session_id": {
                            "type": "string",
                            "format": "uuid",
                            "description": (
                                "Target Muse session UUID. Omit to use the "
                                "bridge's default WeChat session."
                            ),
                        },
                        "batch_key": {
                            "type": "string",
                            "maxLength": MAX_BATCH_KEY_CHARS,
                            "description": (
                                "Batch grouping key. Omit for the session-wide batch."
                            ),
                        },
                    },
                    "required": ["quiet_seconds"],
                    "additionalProperties": False,
                },
            },
            {
                "name": "flush_batch",
                "description": (
                    "Immediately merge and send the pending batch for a Muse "
                    "session and optional batch_key. Returns the delivery "
                    "result, or a successful empty result when no batch is pending."
                ),
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "session_id": {
                            "type": "string",
                            "format": "uuid",
                            "description": (
                                "Target Muse session UUID. Omit to use the "
                                "bridge's default WeChat session."
                            ),
                        },
                        "batch_key": {
                            "type": "string",
                            "maxLength": MAX_BATCH_KEY_CHARS,
                            "description": (
                                "Batch grouping key. Omit for the session-wide batch."
                            ),
                        },
                    },
                    "additionalProperties": False,
                },
            },
            {
                "name": "health",
                "description": (
                    "Return a sanitized bridge and channel health summary. "
                    "No credentials, session content, or VM identifiers are included."
                ),
                "inputSchema": {
                    "type": "object",
                    "properties": {},
                    "additionalProperties": False,
                },
                "annotations": {"readOnlyHint": True},
            },
        ]

    @staticmethod
    def _tool_error(code: str, message: str) -> Dict[str, Any]:
        structured = {
            "ok": False,
            "error": {"code": code, "message": message},
        }
        return {
            "content": [
                {
                    "type": "text",
                    "text": json.dumps(
                        structured,
                        ensure_ascii=False,
                        separators=(",", ":"),
                    ),
                }
            ],
            "structuredContent": structured,
            "isError": True,
        }

    @staticmethod
    def _tool_success(structured: Mapping[str, Any]) -> Dict[str, Any]:
        result = dict(structured)
        return {
            "content": [
                {
                    "type": "text",
                    "text": json.dumps(
                        result,
                        ensure_ascii=False,
                        separators=(",", ":"),
                    ),
                }
            ],
            "structuredContent": result,
            "isError": False,
        }

    async def _tools_call(
        self,
        params: Mapping[str, Any],
    ) -> Dict[str, Any]:
        name = params.get("name")
        if not isinstance(name, str) or not name:
            raise _RpcError(-32602, "Invalid params")
        arguments = params.get("arguments", {})
        if arguments is None:
            arguments = {}
        if not isinstance(arguments, dict):
            return self._tool_error(
                "invalid_arguments",
                "arguments must be an object",
            )
        started = time.monotonic()
        known_tools = {
            "send_message",
            "set_batch_window",
            "flush_batch",
            "health",
        }
        safe_tool = name if name in known_tools else "unknown"
        if name in {"send_message", "set_batch_window", "flush_batch"}:
            raw_target = arguments.get(
                "session_id",
                self._default_session_id,
            )
            target_suffix = _session_suffix(raw_target)
        else:
            target_suffix = "none"
        outcome = "error"
        try:
            if name == "send_message":
                result = await self._send_message_tool(arguments)
                outcome = str(
                    result.get("structuredContent", {}).get("status")
                    or ("error" if result.get("isError") else "ok")
                )
                return result
            if name == "flush_batch":
                result = await self._flush_batch_tool(arguments)
                outcome = str(
                    result.get("structuredContent", {}).get("status")
                    or ("error" if result.get("isError") else "ok")
                )
                return result
            if name == "set_batch_window":
                result = await self._set_batch_window_tool(arguments)
                outcome = str(
                    result.get("structuredContent", {}).get("status")
                    or ("error" if result.get("isError") else "ok")
                )
                return result
            if name == "health":
                if arguments:
                    result = self._tool_error(
                        "invalid_arguments",
                        "health does not accept arguments",
                    )
                    outcome = "error"
                    return result
                result = self._tool_success(self._health_summary())
                outcome = "ok"
                return result
            return self._tool_error("unknown_tool", "Unknown tool")
        except Exception as exc:
            log.warning(
                "MCP tool failed (tool=%s, error=%s)",
                safe_tool,
                type(exc).__name__,
            )
            outcome = "internal_error"
            return self._tool_error(
                "internal_error",
                "Tool execution failed",
            )
        finally:
            elapsed_ms = max(0, int((time.monotonic() - started) * 1000))
            log.info(
                "MCP tool call (tool=%s, target_session_suffix=%s, "
                "result=%s, elapsed_ms=%d)",
                safe_tool,
                target_suffix,
                outcome,
                elapsed_ms,
            )

    async def _send_message_tool(
        self,
        arguments: Mapping[str, Any],
    ) -> Dict[str, Any]:
        allowed = {
            "text",
            "session_id",
            "idempotency_key",
            "batch_quiet_seconds",
            "batch_key",
            "batch_max_wait_seconds",
        }
        if any(key not in allowed for key in arguments):
            return self._tool_error(
                "invalid_arguments",
                "Unknown send_message argument",
            )
        text = arguments.get("text")
        if not isinstance(text, str):
            return self._tool_error(
                "invalid_arguments",
                "text must be a string",
            )
        if not text.strip():
            return self._tool_error(
                "invalid_arguments",
                "text must not be empty",
            )
        if len(text) > self._max_text_chars:
            return self._tool_error(
                "text_too_long",
                f"text exceeds {self._max_text_chars} characters",
            )
        raw_session = arguments.get("session_id")
        if raw_session is None:
            raw_session = self._default_session_id
        try:
            session_id = normalize_session_id(raw_session)
        except ValueError:
            return self._tool_error(
                "invalid_session_id",
                "session_id must be a UUID",
            )
        idempotency_key = arguments.get("idempotency_key")
        if idempotency_key is not None:
            if (
                not isinstance(idempotency_key, str)
                or not idempotency_key
                or len(idempotency_key) > MAX_IDEMPOTENCY_KEY_CHARS
            ):
                return self._tool_error(
                    "invalid_arguments",
                    "idempotency_key must be a non-empty string of at most "
                    f"{MAX_IDEMPOTENCY_KEY_CHARS} characters",
                )
        try:
            raw_quiet_seconds = arguments.get("batch_quiet_seconds")
            quiet_seconds = (
                None
                if raw_quiet_seconds is None
                else validate_batch_quiet_seconds(raw_quiet_seconds)
            )
            batch_key = validate_batch_key(arguments.get("batch_key", ""))
            max_wait_seconds = validate_batch_max_wait_seconds(
                arguments.get("batch_max_wait_seconds")
            )
        except ValueError as exc:
            return self._tool_error(
                "invalid_arguments",
                str(exc),
            )
        try:
            result = await self._batches.submit_message(
                text=text,
                session_id=session_id,
                idempotency_key=idempotency_key,
                batch_quiet_seconds=quiet_seconds,
                batch_key=batch_key,
                batch_max_wait_seconds=max_wait_seconds,
            )
        except McpIdempotencyConflict:
            return self._tool_error(
                "idempotency_conflict",
                "idempotency_key was already used with different content",
            )
        except McpQueueFull:
            return self._tool_error(
                "queue_full",
                "MCP delivery queue is full",
            )
        except McpDeliveryError:
            return self._tool_error(
                "delivery_state_error",
                "Delivery state could not be persisted",
            )
        except ValueError as exc:
            return self._tool_error(
                "invalid_arguments",
                str(exc),
            )
        structured = {"ok": True}
        structured.update(result)
        return self._tool_success(structured)

    async def _set_batch_window_tool(
        self,
        arguments: Mapping[str, Any],
    ) -> Dict[str, Any]:
        allowed = {"quiet_seconds", "session_id", "batch_key"}
        if any(key not in allowed for key in arguments):
            return self._tool_error(
                "invalid_arguments",
                "Unknown set_batch_window argument",
            )
        if "quiet_seconds" not in arguments:
            return self._tool_error(
                "invalid_arguments",
                "quiet_seconds is required",
            )
        raw_session = arguments.get("session_id")
        if raw_session is None:
            raw_session = self._default_session_id
        try:
            session_id = normalize_session_id(raw_session)
        except ValueError:
            return self._tool_error(
                "invalid_session_id",
                "session_id must be a UUID",
            )
        try:
            quiet_seconds = validate_batch_quiet_seconds(
                arguments.get("quiet_seconds")
            )
            batch_key = validate_batch_key(arguments.get("batch_key", ""))
        except ValueError as exc:
            return self._tool_error(
                "invalid_arguments",
                str(exc),
            )
        try:
            result = await self._batches.set_batch_window(
                session_id=session_id,
                batch_key=batch_key,
                quiet_seconds=quiet_seconds,
            )
        except McpQueueFull:
            return self._tool_error(
                "queue_full",
                "MCP batch setting capacity is full",
            )
        except McpDeliveryError:
            return self._tool_error(
                "delivery_state_error",
                "Batch window state could not be persisted or flushed",
            )
        structured = {"ok": True}
        structured.update(result)
        return self._tool_success(structured)

    async def _flush_batch_tool(
        self,
        arguments: Mapping[str, Any],
    ) -> Dict[str, Any]:
        allowed = {"session_id", "batch_key"}
        if any(key not in allowed for key in arguments):
            return self._tool_error(
                "invalid_arguments",
                "Unknown flush_batch argument",
            )
        raw_session = arguments.get("session_id")
        if raw_session is None:
            raw_session = self._default_session_id
        try:
            session_id = normalize_session_id(raw_session)
        except ValueError:
            return self._tool_error(
                "invalid_session_id",
                "session_id must be a UUID",
            )
        try:
            batch_key = validate_batch_key(arguments.get("batch_key", ""))
        except ValueError as exc:
            return self._tool_error(
                "invalid_arguments",
                str(exc),
            )
        try:
            result = await self._batches.flush(
                session_id=session_id,
                batch_key=batch_key,
            )
        except McpQueueFull:
            return self._tool_error(
                "queue_full",
                "MCP delivery queue is full; the batch remains pending",
            )
        except McpDeliveryError:
            return self._tool_error(
                "delivery_state_error",
                "Batch state could not be persisted or flushed",
            )
        structured = {"ok": True}
        structured.update(result)
        return self._tool_success(structured)

    def _health_summary(self) -> Dict[str, Any]:
        try:
            raw = dict(self._health_handler())
        except Exception as exc:
            log.warning(
                "MCP health handler failed (error=%s)",
                type(exc).__name__,
            )
            raw = {}
        summary = {
            key: raw[key]
            for key in MCP_HEALTH_KEYS
            if key in raw
        }
        summary.update(self._batches.stats())
        summary["version"] = __version__
        summary["mcp_enabled"] = True
        summary["mcp_server_enabled"] = True
        summary["mcp_server_status"] = "running"
        return summary
