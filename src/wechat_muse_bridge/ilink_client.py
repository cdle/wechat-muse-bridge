"""WeChat iLink HTTP client, QR login, media transport, and durable polling."""

from __future__ import annotations

import asyncio
import base64
import binascii
import contextlib
import hashlib
import io
import ipaddress
import json
import logging
import math
import os
import re
import struct
import time
import unicodedata
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Awaitable, Callable, Dict, Iterable, List, Mapping, Optional
from urllib.parse import quote, urljoin, urlsplit

import httpx
from cryptography.hazmat.primitives import padding
from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes

from . import __version__
from .storage import (
    ContextStore,
    DurableInbox,
    SeenStore,
    atomic_write_bytes,
    atomic_write_json,
    ensure_private_dir,
    ensure_private_file,
    read_json,
)

log = logging.getLogger(__name__)

CHANNEL_VERSION = "2.4.10"
ILINK_APP_ID = "bot"
ILINK_BOT_TYPE = "3"
ILINK_LONG_POLL_S = 35.0
ILINK_API_TIMEOUT_S = 15.0
ILINK_CDN_TIMEOUT_S = 60.0
ILINK_KEEPALIVE_EXPIRY_S = 300.0
MAX_QR_REFRESHES = 3
MAX_QR_SECONDS = 480.0
MAX_DOWNLOAD_HOST_SUFFIXES = (
    "weixin.qq.com",
    "wx.qq.com",
    "qpic.cn",
)
SAFE_REDIRECT_HOST = re.compile(r"[A-Za-z0-9](?:[A-Za-z0-9.-]{0,251}[A-Za-z0-9])?")
SAFE_FILENAME_STRIP = re.compile(r"[\x00-\x1f\x7f/\\]")
SAFE_FILENAME_SPACE = re.compile(r"\s+")
FALLBACK_MESSAGE_ID_WINDOW_S = 60.0


class IlinkError(RuntimeError):
    pass


class IlinkHttpError(IlinkError):
    def __init__(self, status: int, endpoint: str) -> None:
        super().__init__(f"iLink {endpoint} returned HTTP {status}")
        self.status = status
        self.endpoint = endpoint


class IlinkApiError(IlinkError):
    def __init__(self, code: int, endpoint: str) -> None:
        super().__init__(f"iLink {endpoint} returned error code {code}")
        self.code = code
        self.endpoint = endpoint


class WechatAuthError(IlinkError):
    pass


class ContextTokenError(IlinkError):
    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


class MediaError(IlinkError):
    pass


class _ApiRequestTiming:
    def __init__(self, clock: Callable[[], float]) -> None:
        self._clock = clock
        self._started_at = clock()
        self._observed = False
        self._new_connection = False
        self._connect_started_at: Optional[float] = None
        self._connect_completed_at: Optional[float] = None
        self._tls_started_at: Optional[float] = None
        self._tls_completed_at: Optional[float] = None
        self._send_started_at: Optional[float] = None
        self._headers_sent_at: Optional[float] = None
        self._body_sent_at: Optional[float] = None
        self._response_headers_at: Optional[float] = None
        self._response_body_at: Optional[float] = None

    async def trace(self, name: str, info: Mapping[str, Any]) -> None:
        del info
        now = self._clock()
        self._observed = True
        if name.endswith(".retry.started"):
            self._new_connection = False
            self._connect_started_at = None
            self._connect_completed_at = None
            self._tls_started_at = None
            self._tls_completed_at = None
            self._send_started_at = None
            self._headers_sent_at = None
            self._body_sent_at = None
            self._response_headers_at = None
            self._response_body_at = None
        elif name.endswith(".connect_tcp.started"):
            self._new_connection = True
            self._connect_started_at = now
        elif name.endswith(".connect_tcp.complete"):
            self._connect_completed_at = now
        elif name.endswith(".start_tls.started"):
            self._tls_started_at = now
        elif name.endswith(".start_tls.complete"):
            self._tls_completed_at = now
        elif name.endswith(".send_request_headers.started"):
            self._send_started_at = now
        elif name.endswith(".send_request_headers.complete"):
            self._headers_sent_at = now
        elif name.endswith(".send_request_body.complete"):
            self._body_sent_at = now
        elif name.endswith(".receive_response_headers.complete"):
            self._response_headers_at = now
        elif name.endswith(".receive_response_body.complete"):
            self._response_body_at = now

    @staticmethod
    def _milliseconds(
        started_at: Optional[float],
        completed_at: Optional[float],
    ) -> Optional[int]:
        if started_at is None or completed_at is None:
            return None
        return max(0, int(round((completed_at - started_at) * 1000)))

    @staticmethod
    def _show(value: Optional[int]) -> str:
        return "none" if value is None else str(value)

    def emit(
        self,
        endpoint: str,
        *,
        status: str,
        error: str = "none",
    ) -> None:
        ended_at = self._clock()
        sent_at = self._body_sent_at or self._headers_sent_at
        if self._observed:
            connection = "new" if self._new_connection else "reused"
            connect_ms = (
                self._milliseconds(self._connect_started_at, self._connect_completed_at)
                if self._new_connection
                else 0
            )
            tls_ms = (
                self._milliseconds(self._tls_started_at, self._tls_completed_at)
                if self._tls_started_at is not None
                else 0
            )
        else:
            connection = "unknown"
            connect_ms = None
            tls_ms = None
        send_ms = self._milliseconds(self._send_started_at, sent_at)
        wait_ms = self._milliseconds(sent_at, self._response_headers_at)
        ttfb_ms = self._milliseconds(self._started_at, self._response_headers_at)
        read_ms = self._milliseconds(
            self._response_headers_at,
            self._response_body_at,
        )
        total_ms = max(0, int(round((ended_at - self._started_at) * 1000)))
        safe_endpoint = re.sub(r"[^a-zA-Z0-9_-]", "_", endpoint)[:48] or "unknown"
        message = (
            "iLink API timing endpoint=%s status=%s connection=%s "
            "connect_ms=%s tls_ms=%s send_ms=%s wait_ms=%s ttfb_ms=%s "
            "read_ms=%s total_ms=%d error=%s"
        )
        values = (
            safe_endpoint,
            status,
            connection,
            self._show(connect_ms),
            self._show(tls_ms),
            self._show(send_ms),
            self._show(wait_ms),
            self._show(ttfb_ms),
            self._show(read_ms),
            total_ms,
            re.sub(r"[^a-zA-Z0-9_-]", "_", error)[:64] or "none",
        )
        if safe_endpoint in IlinkApi._INFO_TIMING_ENDPOINTS:
            log.info(message, *values)
        else:
            log.debug(message, *values)


@dataclass(frozen=True)
class IlinkSession:
    bot_token: str
    bot_id: str
    base_url: str
    suggested_owner_id: str = ""
    saved_at: int = 0

    def to_dict(self) -> Dict[str, Any]:
        return {
            "bot_token": self.bot_token,
            "ilink_bot_id": self.bot_id,
            "base_url": self.base_url,
            "suggested_owner_id": self.suggested_owner_id,
            "saved_at": self.saved_at,
        }

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> Optional["IlinkSession"]:
        token = value.get("bot_token")
        bot_id = value.get("ilink_bot_id")
        base_url = value.get("base_url")
        if not all(isinstance(item, str) and item for item in (token, bot_id, base_url)):
            return None
        suggested = value.get("suggested_owner_id")
        saved_at = value.get("saved_at")
        return cls(
            bot_token=token,
            bot_id=bot_id,
            base_url=base_url.rstrip("/"),
            suggested_owner_id=suggested if isinstance(suggested, str) else "",
            saved_at=int(saved_at) if isinstance(saved_at, (int, float)) else 0,
        )


@dataclass(frozen=True)
class IlinkSendResult:
    client_id: str
    server_message_id: Optional[str] = None


@dataclass(frozen=True)
class UploadedMedia:
    filekey: str
    download_param: str
    aes_key_hex: str
    plain_size: int
    cipher_size: int


@dataclass(frozen=True)
class DownloadedMedia:
    path: Path
    kind: str
    filename: str
    size: int
    mime_type: str


@dataclass
class PollCommit:
    queued: List[Dict[str, Any]] = field(default_factory=list)
    dropped_unlisted: int = 0
    dropped_duplicate: int = 0
    dropped_group: int = 0
    dropped_invalid: int = 0
    updated_cursor: bool = False
    poll_returned_at: Optional[float] = None


@dataclass(frozen=True)
class PollFetch:
    raw_messages: List[Any]
    next_cursor: str
    poll_returned_at: float


def _build_client_version(version: str) -> int:
    parts = version.split(".")
    numbers = [int(part) & 0xFF if part.isdigit() else 0 for part in parts[:3]]
    while len(numbers) < 3:
        numbers.append(0)
    return (numbers[0] << 16) | (numbers[1] << 8) | numbers[2]


ILINK_APP_CLIENT_VERSION = _build_client_version(CHANNEL_VERSION)


def _base_info() -> Dict[str, str]:
    return {
        "channel_version": CHANNEL_VERSION,
        "bot_agent": f"wechat-muse-bridge/{__version__}",
    }


def _wechat_uin() -> str:
    random_value = struct.unpack(">I", os.urandom(4))[0]
    return base64.b64encode(str(random_value).encode("ascii")).decode("ascii")


def _common_headers() -> Dict[str, str]:
    return {
        "iLink-App-Id": ILINK_APP_ID,
        "iLink-App-ClientVersion": str(ILINK_APP_CLIENT_VERSION),
    }


def _post_headers(token: Optional[str]) -> Dict[str, str]:
    headers = {
        **_common_headers(),
        "Content-Type": "application/json",
        "AuthorizationType": "ilink_bot_token",
        "X-WECHAT-UIN": _wechat_uin(),
    }
    if token and token.strip():
        headers["Authorization"] = f"Bearer {token.strip()}"
    return headers


def _safe_error_code(response_data: Mapping[str, Any]) -> Optional[int]:
    for key in ("ret", "errcode"):
        value = response_data.get(key)
        if isinstance(value, bool):
            continue
        if isinstance(value, int) and value != 0:
            return value
        if isinstance(value, str) and value.lstrip("-").isdigit() and int(value) != 0:
            return int(value)
    return None


def _message_timestamp_seconds(message: Mapping[str, Any]) -> Optional[float]:
    for key in ("create_time", "createTime", "timestamp", "msg_time", "send_time"):
        raw = message.get(key)
        if isinstance(raw, bool) or raw is None:
            continue
        if isinstance(raw, (int, float)):
            value = float(raw)
        elif isinstance(raw, str) and raw.strip():
            try:
                value = float(raw.strip())
            except ValueError:
                continue
        else:
            continue
        if not math.isfinite(value) or value <= 0:
            continue
        if value > 100_000_000_000:
            value /= 1000.0
        return value
    return None


def _message_id(message: Mapping[str, Any]) -> str:
    value = message.get("message_id")
    if value is not None and str(value).strip():
        return str(value).strip()
    items = message.get("item_list")
    if isinstance(items, list):
        for item in items:
            item_map = item if isinstance(item, dict) else {}
            item_id = item_map.get("msg_id")
            if item_id is not None and str(item_id).strip():
                return str(item_id).strip()
    sender = message.get("from_user_id")
    if not isinstance(sender, str) or not sender:
        return ""
    items = message.get("item_list")
    if not isinstance(items, list) or not items:
        return ""
    timestamp = _message_timestamp_seconds(message)
    if timestamp is None:
        timestamp = time.time()
    window = int(timestamp // FALLBACK_MESSAGE_ID_WINDOW_S)
    content = {
        "message_type": message.get("message_type"),
        "item_list": items,
    }
    try:
        canonical = json.dumps(
            content,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            default=str,
        )
    except (TypeError, ValueError, RecursionError):
        return ""
    digest = hashlib.sha256()
    digest.update(sender.encode("utf-8"))
    digest.update(b"\x00")
    digest.update(str(window).encode("ascii"))
    digest.update(b"\x00")
    digest.update(canonical.encode("utf-8"))
    return "fallback-" + digest.hexdigest()[:32]


def sanitize_filename(raw_name: str, fallback: str = "file.bin") -> str:
    value = unicodedata.normalize("NFKC", raw_name or "").strip()
    value = value.replace("\x00", "")
    value = SAFE_FILENAME_STRIP.sub("_", value)
    value = re.sub(r"\.{2,}", "_", value)
    value = SAFE_FILENAME_SPACE.sub(" ", value).strip(" .")
    value = value.strip("_")
    value = refilename_if_needed(value, fallback)
    encoded = value.encode("utf-8")
    if len(encoded) > 160:
        stem, suffix = os.path.splitext(value)
        suffix = suffix[:20]
        while stem and len((stem + suffix).encode("utf-8")) > 160:
            stem = stem[:-1]
        value = (stem or fallback[:40]) + suffix
    return value or fallback


def refilename_if_needed(value: str, fallback: str) -> str:
    if not value or value in {".", ".."}:
        return fallback
    reserved = {
        "CON",
        "PRN",
        "AUX",
        "NUL",
        "COM1",
        "COM2",
        "COM3",
        "COM4",
        "LPT1",
        "LPT2",
        "LPT3",
    }
    if value.split(".", 1)[0].upper() in reserved:
        return "_" + value
    return value


def aes_ecb_padded_size(plain_size: int) -> int:
    if plain_size < 0:
        raise ValueError("plain_size must not be negative")
    return math.ceil((plain_size + 1) / 16) * 16


def aes_ecb_encrypt(plaintext: bytes, key: bytes) -> bytes:
    if len(key) != 16:
        raise ValueError("AES-128 key must be 16 bytes")
    padder = padding.PKCS7(128).padder()
    padded = padder.update(plaintext) + padder.finalize()
    encryptor = Cipher(algorithms.AES(key), modes.ECB()).encryptor()
    return encryptor.update(padded) + encryptor.finalize()


def aes_ecb_decrypt(ciphertext: bytes, key: bytes) -> bytes:
    if len(key) != 16:
        raise ValueError("AES-128 key must be 16 bytes")
    decryptor = Cipher(algorithms.AES(key), modes.ECB()).decryptor()
    padded = decryptor.update(ciphertext) + decryptor.finalize()
    unpadder = padding.PKCS7(128).unpadder()
    return unpadder.update(padded) + unpadder.finalize()


def parse_aes_key(value: str, *, hex_value: bool = False) -> bytes:
    if not isinstance(value, str) or not value.strip():
        raise MediaError("media AES key is missing")
    text = value.strip()
    candidate_hex = text
    if hex_value:
        if re.fullmatch(r"[0-9a-fA-F]{32}", candidate_hex):
            return bytes.fromhex(candidate_hex)
    else:
        try:
            decoded = base64.b64decode(text, validate=True)
        except (binascii.Error, ValueError):
            decoded = b""
        if len(decoded) == 16:
            return decoded
        if len(decoded) == 32 and re.fullmatch(rb"[0-9a-fA-F]{32}", decoded):
            return bytes.fromhex(decoded.decode("ascii"))
        if len(decoded) == 32:
            with contextlib.suppress(UnicodeDecodeError, ValueError):
                return bytes.fromhex(decoded.decode("ascii"))
    if re.fullmatch(r"[0-9a-fA-F]{32}", candidate_hex):
        return bytes.fromhex(candidate_hex)
    raise MediaError("media AES key has an unsupported encoding")


def encode_media_key(key: bytes) -> str:
    return base64.b64encode(key.hex().encode("ascii")).decode("ascii")


def _host_is_public(hostname: str) -> bool:
    lowered = hostname.rstrip(".").lower()
    if lowered in {"localhost"} or lowered.endswith(".local") or lowered.endswith(".internal"):
        return False
    try:
        return ipaddress.ip_address(lowered).is_global
    except ValueError:
        return "." in lowered


def validate_download_url(url: str) -> str:
    parts = urlsplit(url)
    if parts.scheme != "https" or not parts.hostname:
        raise MediaError("download URL must be https")
    if "@" in parts.netloc or parts.port not in (None, 443):
        raise MediaError("download URL has an invalid origin")
    hostname = parts.hostname.rstrip(".").lower()
    if not _host_is_public(hostname):
        raise MediaError("download URL host is not public")
    if not any(
        hostname == suffix or hostname.endswith("." + suffix)
        for suffix in MAX_DOWNLOAD_HOST_SUFFIXES
    ):
        raise MediaError("download URL host is not an approved WeChat CDN")
    return url


def validate_upload_url(url: str) -> str:
    parts = urlsplit(url)
    if parts.scheme != "https" or not parts.hostname:
        raise MediaError("upload URL must be https")
    if "@" in parts.netloc or parts.port not in (None, 443):
        raise MediaError("upload URL has an invalid origin")
    if not _host_is_public(parts.hostname):
        raise MediaError("upload URL host is not public")
    return url


def validate_redirect_host(host: str) -> str:
    value = host.strip().lower()
    if not SAFE_REDIRECT_HOST.fullmatch(value):
        raise IlinkError("iLink QR redirect host is invalid")
    if not _host_is_public(value):
        raise IlinkError("iLink QR redirect host is not public")
    return value


def validate_ilink_base_url(url: str) -> str:
    parts = urlsplit(url)
    if parts.scheme != "https" or not parts.hostname:
        raise IlinkError("iLink base URL must use https")
    if "@" in parts.netloc or parts.query or parts.fragment:
        raise IlinkError("iLink base URL has an invalid origin")
    if parts.path not in {"", "/"}:
        raise IlinkError("iLink base URL must not include a path")
    if not _host_is_public(parts.hostname):
        raise IlinkError("iLink base URL host is not public")
    return url.rstrip("/")


def build_download_url(media: Mapping[str, Any], cdn_base_url: str) -> str:
    full_url = media.get("full_url")
    if isinstance(full_url, str) and full_url.strip():
        return validate_download_url(full_url.strip())
    query_param = media.get("encrypt_query_param")
    if not isinstance(query_param, str) or not query_param:
        raise MediaError("media has no download source")
    return f"{cdn_base_url.rstrip('/')}/download?encrypted_query_param={quote(query_param, safe='')}"


def build_upload_url(
    *,
    upload_full_url: Optional[str],
    upload_param: Optional[str],
    filekey: str,
    cdn_base_url: str,
) -> str:
    if upload_full_url and upload_full_url.strip():
        return validate_upload_url(upload_full_url.strip())
    if upload_param:
        return (
            f"{cdn_base_url.rstrip('/')}/upload"
            f"?encrypted_query_param={quote(upload_param, safe='')}"
            f"&filekey={quote(filekey, safe='')}"
        )
    raise MediaError("getUploadUrl returned no upload URL")


def detect_media_kind(path: Path, requested: str = "auto") -> str:
    if requested in {"image", "video", "file"}:
        return requested
    if requested != "auto":
        raise ValueError("media kind must be auto, image, video, or file")
    suffix = path.suffix.lower()
    if suffix in {".jpg", ".jpeg", ".png", ".gif", ".webp", ".bmp", ".tiff", ".tif"}:
        return "image"
    if suffix in {".mp4", ".mov", ".m4v", ".webm", ".mkv", ".avi", ".mpeg", ".mpg"}:
        return "video"
    return "file"


def guess_mime_type(filename: str) -> str:
    suffix = Path(filename).suffix.lower()
    mapping = {
        ".jpg": "image/jpeg",
        ".jpeg": "image/jpeg",
        ".png": "image/png",
        ".gif": "image/gif",
        ".webp": "image/webp",
        ".mp4": "video/mp4",
        ".mov": "video/quicktime",
        ".wav": "audio/wav",
        ".silk": "audio/silk",
        ".pdf": "application/pdf",
        ".txt": "text/plain",
        ".md": "text/markdown",
        ".json": "application/json",
        ".docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        ".xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        ".pptx": "application/vnd.openxmlformats-officedocument.presentationml.presentation",
    }
    return mapping.get(suffix, "application/octet-stream")


class IlinkApi:
    _INFO_TIMING_ENDPOINTS = frozenset(
        {
            "sendmessage",
            "sendtyping",
            "getconfig",
            "getupdates",
            "getuploadurl",
        }
    )

    def __init__(
        self,
        *,
        base_url: str,
        token: Optional[str] = None,
        client: Optional[httpx.AsyncClient] = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.token = token
        self._clock = clock
        self._owns_client = client is None
        if client is None:
            self._client = self._new_client(trust_env=False)
            self._media_client = self._new_client(trust_env=True)
        else:
            self._client = client
            self._media_client = client

    @staticmethod
    def _new_client(*, trust_env: bool) -> httpx.AsyncClient:
        return httpx.AsyncClient(
            timeout=httpx.Timeout(
                ILINK_API_TIMEOUT_S,
                connect=10.0,
                read=ILINK_LONG_POLL_S + 5.0,
                write=20.0,
                pool=10.0,
            ),
            follow_redirects=False,
            trust_env=trust_env,
            limits=httpx.Limits(
                max_connections=100,
                max_keepalive_connections=20,
                keepalive_expiry=ILINK_KEEPALIVE_EXPIRY_S,
            ),
        )

    async def close(self) -> None:
        if self._owns_client:
            await self._client.aclose()
            await self._media_client.aclose()

    def set_session(self, token: str, base_url: str) -> None:
        self.token = token
        self.base_url = base_url.rstrip("/")

    async def _request_json_response(
        self,
        method: str,
        url: str,
        *,
        endpoint: str,
        content: Optional[bytes] = None,
        headers: Optional[Mapping[str, str]] = None,
        timeout: Optional[float] = None,
    ) -> httpx.Response:
        timing = _ApiRequestTiming(self._clock)
        request = self._client.build_request(
            method,
            url,
            content=content,
            headers=headers,
            timeout=timeout or ILINK_API_TIMEOUT_S,
        )
        request.extensions["trace"] = timing.trace
        try:
            response = await self._client.send(request)
        except asyncio.CancelledError:
            timing.emit(endpoint, status="cancelled", error="CancelledError")
            raise
        except Exception as exc:
            timing.emit(endpoint, status="error", error=type(exc).__name__)
            raise
        timing.emit(endpoint, status=str(response.status_code))
        return response

    async def _post_json(
        self,
        path: str,
        body: Mapping[str, Any],
        *,
        endpoint: str,
        base_url: Optional[str] = None,
        timeout: Optional[float] = None,
        include_token: bool = True,
    ) -> Dict[str, Any]:
        url = (base_url or self.base_url).rstrip("/") + "/" + path.lstrip("/")
        token = self.token if include_token else None
        response = await self._request_json_response(
            "POST",
            url,
            content=json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode("utf-8"),
            headers=_post_headers(token),
            endpoint=endpoint,
            timeout=timeout or ILINK_API_TIMEOUT_S,
        )
        if response.status_code >= 400:
            raise IlinkHttpError(response.status_code, endpoint)
        if not response.content:
            return {}
        try:
            decoded = json.loads(response.content)
        except (ValueError, UnicodeError, RecursionError) as exc:
            raise IlinkError(f"iLink {endpoint} returned invalid JSON") from exc
        if not isinstance(decoded, dict):
            raise IlinkError(f"iLink {endpoint} returned a non-object response")
        code = _safe_error_code(decoded)
        if code is not None:
            raise IlinkApiError(code, endpoint)
        return decoded

    async def _get_json(
        self,
        path: str,
        *,
        endpoint: str,
        base_url: Optional[str] = None,
        timeout: Optional[float] = None,
    ) -> Dict[str, Any]:
        url = (base_url or self.base_url).rstrip("/") + "/" + path.lstrip("/")
        response = await self._request_json_response(
            "GET",
            url,
            headers=_common_headers(),
            endpoint=endpoint,
            timeout=timeout or ILINK_API_TIMEOUT_S,
        )
        if response.status_code >= 400:
            raise IlinkHttpError(response.status_code, endpoint)
        try:
            decoded = json.loads(response.content)
        except (ValueError, UnicodeError, RecursionError) as exc:
            raise IlinkError(f"iLink {endpoint} returned invalid JSON") from exc
        if not isinstance(decoded, dict):
            raise IlinkError(f"iLink {endpoint} returned a non-object response")
        code = _safe_error_code(decoded)
        if code is not None:
            raise IlinkApiError(code, endpoint)
        return decoded

    async def fetch_qr(self, bot_type: str = ILINK_BOT_TYPE) -> Dict[str, Any]:
        path = f"ilink/bot/get_bot_qrcode?bot_type={quote(bot_type, safe='')}"
        try:
            return await self._post_json(
                path,
                {"local_token_list": []},
                endpoint="get_bot_qrcode",
                include_token=False,
            )
        except IlinkHttpError as exc:
            if exc.status not in (404, 405):
                raise
            return await self._get_json(path, endpoint="get_bot_qrcode")

    async def poll_qr_status(
        self,
        qrcode: str,
        *,
        base_url: Optional[str] = None,
        verify_code: Optional[str] = None,
    ) -> Dict[str, Any]:
        path = f"ilink/bot/get_qrcode_status?qrcode={quote(qrcode, safe='')}"
        if verify_code:
            path += f"&verify_code={quote(verify_code, safe='')}"
        return await self._get_json(
            path,
            endpoint="get_qrcode_status",
            base_url=base_url,
            timeout=ILINK_LONG_POLL_S,
        )

    async def get_updates(self, cursor: str) -> Dict[str, Any]:
        try:
            return await self._post_json(
                "ilink/bot/getupdates",
                {"get_updates_buf": cursor, "base_info": _base_info()},
                endpoint="getupdates",
                timeout=ILINK_LONG_POLL_S,
            )
        except httpx.TimeoutException:
            return {"ret": 0, "msgs": [], "get_updates_buf": cursor}

    async def send_message(self, message: Mapping[str, Any]) -> Dict[str, Any]:
        return await self._post_json(
            "ilink/bot/sendmessage",
            {"msg": dict(message), "base_info": _base_info()},
            endpoint="sendmessage",
        )

    async def get_config(self, user_id: str, context_token: Optional[str]) -> Dict[str, Any]:
        return await self._post_json(
            "ilink/bot/getconfig",
            {
                "ilink_user_id": user_id,
                "context_token": context_token,
                "base_info": _base_info(),
            },
            endpoint="getconfig",
            timeout=10.0,
        )

    async def send_typing(
        self,
        user_id: str,
        typing_ticket: str,
        status: int,
    ) -> None:
        await self._post_json(
            "ilink/bot/sendtyping",
            {
                "ilink_user_id": user_id,
                "typing_ticket": typing_ticket,
                "status": status,
                "base_info": _base_info(),
            },
            endpoint="sendtyping",
            timeout=10.0,
        )

    async def get_upload_url(self, payload: Mapping[str, Any]) -> Dict[str, Any]:
        body = dict(payload)
        body["base_info"] = _base_info()
        return await self._post_json(
            "ilink/bot/getuploadurl",
            body,
            endpoint="getuploadurl",
            timeout=ILINK_API_TIMEOUT_S,
        )

    async def cdn_upload(self, url: str, ciphertext: bytes) -> str:
        validated_url = validate_upload_url(url)
        last_error: Optional[Exception] = None
        for attempt in range(1, 4):
            try:
                response = await self._media_client.post(
                    validated_url,
                    content=ciphertext,
                    headers={"Content-Type": "application/octet-stream"},
                    timeout=ILINK_CDN_TIMEOUT_S,
                    follow_redirects=False,
                )
            except (httpx.TimeoutException, httpx.NetworkError, httpx.TransportError) as exc:
                last_error = exc
                if attempt < 3:
                    await asyncio.sleep(0.5 * attempt)
                    continue
                raise MediaError("CDN upload failed") from exc
            if 400 <= response.status_code < 500:
                raise MediaError(f"CDN upload refused with HTTP {response.status_code}")
            if response.status_code != 200:
                last_error = MediaError(
                    f"CDN upload returned HTTP {response.status_code}"
                )
                if attempt < 3:
                    await asyncio.sleep(0.5 * attempt)
                    continue
                raise last_error
            download_param = response.headers.get("x-encrypted-param")
            if not download_param:
                last_error = MediaError(
                    "CDN upload response omitted x-encrypted-param"
                )
                if attempt < 3:
                    await asyncio.sleep(0.5 * attempt)
                    continue
                raise last_error
            return download_param
        raise MediaError("CDN upload failed") from last_error

    async def download_to_file(self, url: str, destination: Path, max_bytes: int) -> int:
        validated_url = validate_download_url(url)
        ensure_private_dir(destination.parent)
        temporary = destination.with_name(
            destination.name + "." + uuid.uuid4().hex + ".part"
        )
        total = 0
        try:
            downloaded = False
            for redirect_count in range(4):
                current_url = validate_download_url(validated_url)
                async with self._media_client.stream(
                    "GET",
                    current_url,
                    timeout=ILINK_CDN_TIMEOUT_S,
                    follow_redirects=False,
                ) as response:
                    if response.status_code in {301, 302, 303, 307, 308}:
                        location = response.headers.get("location")
                        if not location or redirect_count >= 3:
                            raise MediaError("CDN download redirect limit exceeded")
                        validated_url = validate_download_url(urljoin(current_url, location))
                        continue
                    if response.status_code != 200:
                        raise MediaError(f"CDN download returned HTTP {response.status_code}")
                    declared = response.headers.get("content-length")
                    if declared and declared.isdigit() and int(declared) > max_bytes:
                        raise MediaError("CDN download exceeds configured size limit")
                    with temporary.open("wb") as output:
                        os.chmod(temporary, 0o600)
                        async for chunk in response.aiter_bytes(64 * 1024):
                            total += len(chunk)
                            if total > max_bytes:
                                raise MediaError("CDN download exceeds configured size limit")
                            output.write(chunk)
                        output.flush()
                        os.fsync(output.fileno())
                    downloaded = True
                    break
            if not downloaded:
                raise MediaError("CDN download did not complete")
            os.replace(temporary, destination)
            return total
        except BaseException:
            with contextlib.suppress(OSError):
                temporary.unlink()
            raise


async def _render_qr_default(content: str, state_dir: Optional[Path] = None) -> None:
    if content.startswith("data:image/"):
        if state_dir is not None and "," in content:
            try:
                encoded = content.split(",", 1)[1]
                image_bytes = base64.b64decode(encoded, validate=True)
                image_path = state_dir / "wechat" / "login_qr.png"
                atomic_write_bytes(image_path, image_bytes)
                try:
                    from PIL import Image

                    with Image.open(io.BytesIO(image_bytes)) as image:
                        grayscale = image.convert("L")
                        width = 42
                        height = max(1, int(grayscale.height * width / max(1, grayscale.width)))
                        resized = grayscale.resize(
                            (width, height),
                            Image.Resampling.NEAREST,
                        )
                        framed = Image.new("L", (width + 4, height + 4), 255)
                        framed.paste(resized, (2, 2))
                        for row in range(0, framed.height - 1, 2):
                            cells: List[str] = []
                            for column in range(framed.width):
                                top = framed.getpixel((column, row)) < 128
                                bottom = framed.getpixel((column, row + 1)) < 128
                                if top and bottom:
                                    cell = "█"
                                elif top:
                                    cell = "▀"
                                elif bottom:
                                    cell = "▄"
                                else:
                                    cell = " "
                                cells.append(cell * 2)
                            print("".join(cells))
                except Exception:
                    pass
                print(f"二维码图片已保存到 {image_path}，请用微信扫描。")
            except (ValueError, binascii.Error):
                print("二维码图片解析失败，请在登录终端重新生成。")
        return
    try:
        import qrcode

        code = qrcode.QRCode(border=1)
        code.add_data(content)
        code.make(fit=True)
        code.print_ascii(invert=True)
    except Exception:
        print("二维码终端渲染不可用。")
    if content.startswith("http://") or content.startswith("https://"):
        print(f"二维码链接：{content}")


async def login_with_qr(
    *,
    api: IlinkApi,
    state_dir: Path,
    timeout_s: float = MAX_QR_SECONDS,
    render_qr: Optional[Callable[[str], Awaitable[None]]] = None,
    request_verify_code: Optional[Callable[[str], Awaitable[str]]] = None,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> IlinkSession:
    ensure_private_dir(state_dir / "wechat")
    if render_qr is None:
        async def default_render(content: str) -> None:
            await _render_qr_default(content, state_dir)

        render_qr = default_render
    if request_verify_code is None:
        async def default_verify(prompt: str) -> str:
            return await asyncio.to_thread(input, prompt)

        request_verify_code = default_verify

    started = clock()
    refresh_count = 0
    current_base_url = api.base_url.rstrip("/")
    qr_response = await api.fetch_qr()
    qrcode_id = qr_response.get("qrcode")
    qr_content = qr_response.get("qrcode_img_content")
    if not isinstance(qrcode_id, str) or not qrcode_id or not isinstance(qr_content, str):
        raise IlinkError("get_bot_qrcode response is incomplete")
    await render_qr(qr_content)
    verify_code: Optional[str] = None
    scanned_notice_shown = False

    while clock() - started < timeout_s:
        try:
            status_response = await api.poll_qr_status(
                qrcode_id,
                base_url=current_base_url,
                verify_code=verify_code,
            )
        except (httpx.TimeoutException, httpx.TransportError):
            await sleep(1.0)
            continue
        except IlinkHttpError as exc:
            if exc.status in {502, 503, 504, 524}:
                await sleep(1.0)
                continue
            raise
        status = status_response.get("status")
        if status == "wait":
            await sleep(1.0)
            continue
        if status == "scaned":
            verify_code = None
            if not scanned_notice_shown:
                print("已扫码，请在微信中确认。")
                scanned_notice_shown = True
            await sleep(1.0)
            continue
        if status == "scaned_but_redirect":
            redirect_host = status_response.get("redirect_host")
            if not isinstance(redirect_host, str) or not redirect_host:
                raise IlinkError("iLink QR redirect omitted redirect_host")
            current_base_url = "https://" + validate_redirect_host(redirect_host)
            continue
        if status == "need_verifycode":
            prompt = "请输入微信显示的数字验证码：" if verify_code is None else "验证码不匹配，请重新输入："
            verify_code = (await request_verify_code(prompt)).strip()
            continue
        if status == "verify_code_blocked":
            raise IlinkError("微信阻止了本次登录的数字验证")
        if status == "expired":
            if refresh_count >= MAX_QR_REFRESHES:
                raise IlinkError("二维码多次过期，登录流程已停止")
            refresh_count += 1
            current_base_url = api.base_url.rstrip("/")
            qr_response = await api.fetch_qr()
            qrcode_id = qr_response.get("qrcode")
            qr_content = qr_response.get("qrcode_img_content")
            if not isinstance(qrcode_id, str) or not qrcode_id or not isinstance(qr_content, str):
                raise IlinkError("refreshed QR response is incomplete")
            verify_code = None
            scanned_notice_shown = False
            await render_qr(qr_content)
            print(f"二维码已刷新（{refresh_count}/{MAX_QR_REFRESHES}）。")
            continue
        if status == "confirmed":
            bot_token = status_response.get("bot_token")
            bot_id = status_response.get("ilink_bot_id")
            if not isinstance(bot_token, str) or not bot_token or not isinstance(bot_id, str) or not bot_id:
                raise IlinkError("登录确认缺少 bot 凭据")
            returned_base_url = status_response.get("baseurl")
            base_url = (
                validate_ilink_base_url(returned_base_url.strip())
                if isinstance(returned_base_url, str) and returned_base_url.strip()
                else api.base_url.rstrip("/")
            )
            owner_hint = status_response.get("ilink_user_id")
            session = IlinkSession(
                bot_token=bot_token,
                bot_id=bot_id,
                base_url=base_url,
                suggested_owner_id=owner_hint if isinstance(owner_hint, str) else "",
                saved_at=int(time.time()),
            )
            atomic_write_json(state_dir / "wechat" / "session.json", session.to_dict())
            api.set_session(session.bot_token, session.base_url)
            return session
        if status == "binded_redirect":
            raise IlinkError("该微信已绑定到其他机器人，请先在微信中解除绑定")
        await sleep(1.0)
    raise IlinkError("二维码登录超时")


class IlinkClient:
    def __init__(
        self,
        *,
        api: IlinkApi,
        cdn_base_url: str,
        context_store: ContextStore,
        max_outbound_file_bytes: int,
    ) -> None:
        self.api = api
        self.cdn_base_url = cdn_base_url.rstrip("/")
        self.contexts = context_store
        self.max_outbound_file_bytes = max_outbound_file_bytes
        self._typing_failure_warned: set[str] = set()

    @classmethod
    def from_session(
        cls,
        *,
        session: IlinkSession,
        state_dir: Path,
        cdn_base_url: str,
        client: Optional[httpx.AsyncClient] = None,
        max_outbound_file_bytes: int = 100 * 1024 * 1024,
    ) -> "IlinkClient":
        api = IlinkApi(base_url=session.base_url, token=session.bot_token, client=client)
        return cls(
            api=api,
            cdn_base_url=cdn_base_url,
            context_store=ContextStore(state_dir / "wechat" / "contexts.json"),
            max_outbound_file_bytes=max_outbound_file_bytes,
        )

    async def close(self) -> None:
        await self.api.close()

    def _resolve_context(
        self,
        user_id: str,
        context_token: Optional[str],
        *,
        require_context: bool,
    ) -> Optional[str]:
        token = context_token or self.contexts.context_token(user_id)
        if require_context and not token:
            raise ContextTokenError("context_token_missing")
        return token

    async def send_text(
        self,
        user_id: str,
        text: str,
        *,
        context_token: Optional[str] = None,
        require_context: bool = False,
        client_id: Optional[str] = None,
    ) -> IlinkSendResult:
        if not text:
            raise ValueError("text must not be empty")
        token = self._resolve_context(user_id, context_token, require_context=require_context)
        client_id = client_id or f"wmb-{uuid.uuid4().hex}"
        message: Dict[str, Any] = {
            "from_user_id": "",
            "to_user_id": user_id,
            "client_id": client_id,
            "message_type": 2,
            "message_state": 2,
            "item_list": [{"type": 1, "text_item": {"text": text}}],
        }
        if token:
            message["context_token"] = token
        try:
            response = await self.api.send_message(message)
        except IlinkHttpError as exc:
            if require_context and exc.status in (400, 401, 403, 404, 409):
                raise ContextTokenError("context_token_expired_or_rejected") from exc
            raise
        except IlinkApiError as exc:
            if require_context:
                raise ContextTokenError("context_token_expired_or_rejected") from exc
            raise
        server_id = response.get("message_id")
        return IlinkSendResult(
            client_id=client_id,
            server_message_id=str(server_id) if server_id is not None else None,
        )

    async def _upload_file(
        self,
        path: Path,
        user_id: str,
        media_kind: str,
        *,
        context_token: Optional[str],
        require_context: bool,
    ) -> UploadedMedia:
        token = self._resolve_context(user_id, context_token, require_context=require_context)
        if token is None:
            log.warning("iLink media upload is proceeding without a context token")
        size = path.stat().st_size
        if size <= 0:
            raise MediaError("cannot send an empty file")
        if size > self.max_outbound_file_bytes:
            raise MediaError("file exceeds configured outbound size limit")
        plaintext = path.read_bytes()
        raw_md5 = hashlib.md5(plaintext, usedforsecurity=False).hexdigest()
        key = os.urandom(16)
        ciphertext_size = aes_ecb_padded_size(size)
        filekey = os.urandom(16).hex()
        media_type = {"image": 1, "video": 2, "file": 3}[media_kind]
        try:
            upload_response = await self.api.get_upload_url(
                {
                    "filekey": filekey,
                    "media_type": media_type,
                    "to_user_id": user_id,
                    "rawsize": size,
                    "rawfilemd5": raw_md5,
                    "filesize": ciphertext_size,
                    "no_need_thumb": True,
                    "aeskey": key.hex(),
                }
            )
        except IlinkHttpError as exc:
            if require_context and exc.status in (400, 401, 403, 404, 409):
                raise ContextTokenError("context_token_expired_or_rejected") from exc
            raise
        except IlinkApiError as exc:
            if require_context:
                raise ContextTokenError("context_token_expired_or_rejected") from exc
            raise
        upload_url = build_upload_url(
            upload_full_url=upload_response.get("upload_full_url")
            if isinstance(upload_response.get("upload_full_url"), str)
            else None,
            upload_param=upload_response.get("upload_param")
            if isinstance(upload_response.get("upload_param"), str)
            else None,
            filekey=filekey,
            cdn_base_url=self.cdn_base_url,
        )
        ciphertext = aes_ecb_encrypt(plaintext, key)
        if len(ciphertext) != ciphertext_size:
            raise MediaError("AES ciphertext size invariant failed")
        download_param = await self.api.cdn_upload(upload_url, ciphertext)
        return UploadedMedia(
            filekey=filekey,
            download_param=download_param,
            aes_key_hex=key.hex(),
            plain_size=size,
            cipher_size=ciphertext_size,
        )

    @staticmethod
    def _media_reference(uploaded: UploadedMedia) -> Dict[str, Any]:
        return {
            "encrypt_query_param": uploaded.download_param,
            "aes_key": base64.b64encode(uploaded.aes_key_hex.encode("ascii")).decode("ascii"),
            "encrypt_type": 1,
        }

    async def send_media(
        self,
        user_id: str,
        path: Path,
        *,
        media_kind: str = "auto",
        caption: str = "",
        context_token: Optional[str] = None,
        require_context: bool = False,
    ) -> IlinkSendResult:
        resolved_kind = detect_media_kind(path, media_kind)
        uploaded = await self._upload_file(
            path,
            user_id,
            resolved_kind,
            context_token=context_token,
            require_context=require_context,
        )
        if caption:
            await self.send_text(
                user_id,
                caption,
                context_token=context_token,
                require_context=require_context,
            )
        media_reference = self._media_reference(uploaded)
        if resolved_kind == "image":
            item: Dict[str, Any] = {
                "type": 2,
                "image_item": {
                    "media": media_reference,
                    "mid_size": uploaded.cipher_size,
                },
            }
        elif resolved_kind == "video":
            item = {
                "type": 5,
                "video_item": {
                    "media": media_reference,
                    "video_size": uploaded.cipher_size,
                },
            }
        else:
            item = {
                "type": 4,
                "file_item": {
                    "media": media_reference,
                    "file_name": path.name,
                    "len": str(uploaded.plain_size),
                },
            }
        token = self._resolve_context(user_id, context_token, require_context=require_context)
        client_id = f"wmb-{uuid.uuid4().hex}"
        message: Dict[str, Any] = {
            "from_user_id": "",
            "to_user_id": user_id,
            "client_id": client_id,
            "message_type": 2,
            "message_state": 2,
            "item_list": [item],
        }
        if token:
            message["context_token"] = token
        try:
            response = await self.api.send_message(message)
        except IlinkHttpError as exc:
            if require_context and exc.status in (400, 401, 403, 404, 409):
                raise ContextTokenError("context_token_expired_or_rejected") from exc
            raise
        except IlinkApiError as exc:
            if require_context:
                raise ContextTokenError("context_token_expired_or_rejected") from exc
            raise
        server_id = response.get("message_id")
        return IlinkSendResult(
            client_id=client_id,
            server_message_id=str(server_id) if server_id is not None else None,
        )

    async def update_typing(
        self,
        user_id: str,
        *,
        status: int,
        context_token: Optional[str] = None,
        timing_base: Optional[float] = None,
        timing_id: str = "",
    ) -> bool:
        token = context_token or self.contexts.context_token(user_id)
        ticket = self.contexts.typing_ticket(user_id)

        def warn_failure_once() -> None:
            if user_id in self._typing_failure_warned:
                return
            self._typing_failure_warned.add(user_id)
            log.warning(
                "iLink typing update failed (%s); suppressing repeats until success",
                "start" if status == 1 else "stop",
            )

        async def fetch_ticket() -> Optional[str]:
            config = await self.api.get_config(user_id, token)
            candidate = config.get("typing_ticket")
            if not isinstance(candidate, str) or not candidate:
                return None
            self.contexts.set_typing_ticket(user_id, candidate)
            return candidate

        def log_timing(
            event: str,
            *,
            attempt: int,
            outcome: Optional[str] = None,
        ) -> None:
            if timing_base is None:
                return
            elapsed_ms = max(
                0,
                int((time.monotonic() - timing_base) * 1000),
            )
            suffix = f" outcome={outcome}" if outcome else ""
            log.info(
                "typing timing id=%s event=%s elapsed_ms=%d attempt=%d%s",
                timing_id or "unknown",
                event,
                elapsed_ms,
                attempt,
                suffix,
            )

        async def send_ticket(candidate: str, *, attempt: int) -> None:
            log_timing(
                "typing_send_start",
                attempt=attempt,
            )
            try:
                await self.api.send_typing(user_id, candidate, status)
            except asyncio.CancelledError:
                raise
            except Exception:
                log_timing(
                    "typing_send_return",
                    attempt=attempt,
                    outcome="error",
                )
                raise
            log_timing(
                "typing_send_return",
                attempt=attempt,
                outcome="ok",
            )

        try:
            if not ticket:
                if status != 1:
                    return False
                ticket = await fetch_ticket()
                if not ticket:
                    warn_failure_once()
                    return False
            try:
                await send_ticket(ticket, attempt=1)
                self._typing_failure_warned.discard(user_id)
                return True
            except asyncio.CancelledError:
                raise
            except Exception:
                pass
            fresh = await fetch_ticket()
            if not fresh:
                warn_failure_once()
                return False
            await send_ticket(fresh, attempt=2)
            self._typing_failure_warned.discard(user_id)
            return True
        except asyncio.CancelledError:
            raise
        except Exception:
            warn_failure_once()
            return False

    async def download_item(
        self,
        item: Mapping[str, Any],
        *,
        destination_dir: Path,
        max_bytes: int,
    ) -> DownloadedMedia:
        item_type = item.get("type")
        item_key = {
            2: "image_item",
            3: "voice_item",
            4: "file_item",
            5: "video_item",
        }.get(item_type)
        if item_key is None:
            raise MediaError("unsupported inbound media type")
        content = item.get(item_key)
        if not isinstance(content, dict):
            raise MediaError("inbound media item is missing its content object")
        media = content.get("media")
        media_map = media if isinstance(media, dict) else {}
        raw_key: Optional[str] = None
        key_is_hex = False
        if item_type == 2:
            image_key = content.get("aeskey")
            if isinstance(image_key, str) and image_key.strip():
                raw_key = image_key
                key_is_hex = True
            media_key = media_map.get("aes_key")
            if raw_key is None and isinstance(media_key, str):
                raw_key = media_key
        else:
            media_key = media_map.get("aes_key")
            if isinstance(media_key, str):
                raw_key = media_key
        if item_type == 2 and isinstance(content.get("url"), str) and not media_map:
            source_url = validate_download_url(content["url"])
            raw_key = None
        else:
            source_url = build_download_url(media_map, self.cdn_base_url)
        if item_type == 3:
            kind = "voice"
            original_name = "voice.silk"
        elif item_type == 2:
            kind = "image"
            original_name = "image.bin"
        elif item_type == 5:
            kind = "video"
            original_name = "video.bin"
        else:
            kind = "file"
            raw_name = content.get("file_name")
            original_name = sanitize_filename(raw_name if isinstance(raw_name, str) else "file.bin")
        safe_name = sanitize_filename(original_name)
        unique = hashlib.sha256(
            f"{source_url}|{safe_name}".encode("utf-8")
        ).hexdigest()[:10]
        final_name = f"{unique}-{safe_name}"
        ensure_private_dir(destination_dir)
        encrypted_path = destination_dir / (final_name + ".download")
        plaintext_path = destination_dir / final_name
        try:
            downloaded_size = await self.api.download_to_file(
                source_url,
                encrypted_path,
                max_bytes + 32,
            )
            if raw_key:
                key = parse_aes_key(raw_key, hex_value=key_is_hex)
                ciphertext = encrypted_path.read_bytes()
                plaintext = await asyncio.to_thread(aes_ecb_decrypt, ciphertext, key)
                atomic_write_bytes(plaintext_path, plaintext)
            else:
                if downloaded_size > max_bytes:
                    raise MediaError("media exceeds configured size limit")
                os.replace(encrypted_path, plaintext_path)
            size = plaintext_path.stat().st_size
            if size > max_bytes:
                raise MediaError("media exceeds configured size limit")
            if item_type == 4:
                expected_size = content.get("len")
                if isinstance(expected_size, (str, int)) and str(expected_size).isdigit():
                    if size != int(expected_size):
                        raise MediaError("downloaded file size does not match metadata")
                expected_md5 = content.get("md5")
                if isinstance(expected_md5, str) and expected_md5:
                    actual_md5 = hashlib.md5(
                        plaintext_path.read_bytes(), usedforsecurity=False
                    ).hexdigest()
                    if actual_md5 != expected_md5.lower():
                        raise MediaError("downloaded file checksum does not match metadata")
            return DownloadedMedia(
                path=plaintext_path,
                kind=kind,
                filename=safe_name,
                size=size,
                mime_type=guess_mime_type(safe_name),
            )
        except BaseException:
            with contextlib.suppress(OSError):
                encrypted_path.unlink()
            with contextlib.suppress(OSError):
                plaintext_path.unlink()
            raise
        finally:
            with contextlib.suppress(OSError):
                encrypted_path.unlink()


def _masked_user(user_id: str) -> str:
    digest = hashlib.sha256(user_id.encode("utf-8")).hexdigest()[:10]
    return f"user:{digest}"


def _group_message(message: Mapping[str, Any]) -> bool:
    group_id = message.get("group_id")
    return isinstance(group_id, str) and bool(group_id.strip())


class IlinkPoller:
    """Fetch once, then filter, deduplicate, enqueue, and commit the cursor."""

    def __init__(
        self,
        *,
        client: IlinkClient,
        wechat_dir: Path,
        inbox: DurableInbox,
        seen: SeenStore,
        contexts: ContextStore,
    ) -> None:
        self.client = client
        self.wechat_dir = wechat_dir
        self.inbox = inbox
        self.seen = seen
        self.contexts = contexts
        self.poll_path = wechat_dir / "poll.json"
        poll_state = read_json(self.poll_path, {})
        self.cursor = (
            poll_state.get("get_updates_buf", "")
            if isinstance(poll_state, dict) and isinstance(poll_state.get("get_updates_buf"), str)
            else ""
        )
        self._persisted_cursor = self.cursor
        self._fetch_inflight = False

    def reconcile_recovered(self, pending: Iterable[Mapping[str, Any]]) -> None:
        ids = [str(item["id"]) for item in pending if item.get("id")]
        if self.seen.extend(ids):
            self.seen.save()

    def _save_cursor(self, cursor: Optional[str] = None) -> None:
        atomic_write_json(
            self.poll_path,
            {
                "get_updates_buf": self.cursor if cursor is None else cursor,
                "updated_at": int(time.time()),
            },
        )

    def rollback_uncommitted_cursor(self) -> None:
        self.cursor = self._persisted_cursor

    def has_capacity_for_fetch(self, fetch: PollFetch) -> bool:
        # A raw-message upper bound is deliberately conservative: ignored,
        # duplicate, or non-owner items may pause the pipeline briefly, but a
        # batch that fits here can never hit the durable queue cap halfway
        # through processing after a newer cursor poll has already started.
        return self.inbox.capacity_remaining() >= len(fetch.raw_messages)

    async def fetch_once(self) -> PollFetch:
        if self._fetch_inflight:
            raise IlinkError("concurrent getupdates request is not allowed")
        self._fetch_inflight = True
        cursor = self.cursor
        try:
            try:
                response = await self.client.api.get_updates(cursor)
                poll_returned_at = time.monotonic()
            except IlinkApiError as exc:
                if exc.code == -14:
                    raise WechatAuthError("iLink session expired") from exc
                raise
            except IlinkHttpError as exc:
                if exc.status in (401, 403):
                    raise WechatAuthError("iLink session rejected") from exc
                raise
            error_code = _safe_error_code(response)
            if error_code is not None:
                if error_code == -14:
                    raise WechatAuthError("iLink session expired")
                raise IlinkApiError(error_code, "getupdates")
            messages = response.get("msgs")
            raw_messages = list(messages) if isinstance(messages, list) else []
            next_cursor = response.get("get_updates_buf")
            if not isinstance(next_cursor, str):
                next_cursor = cursor
            self.cursor = next_cursor
            return PollFetch(
                raw_messages=raw_messages,
                next_cursor=next_cursor,
                poll_returned_at=poll_returned_at,
            )
        finally:
            self._fetch_inflight = False

    def process_fetch(
        self,
        fetch: PollFetch,
        owner_ids: frozenset[str],
        *,
        on_queued: Optional[Callable[[Dict[str, Any]], None]] = None,
    ) -> PollCommit:
        result = PollCommit()
        result.poll_returned_at = fetch.poll_returned_at
        queued_ids: List[str] = []
        batch_seen: set[str] = set()
        for raw_message in fetch.raw_messages:
            message = raw_message if isinstance(raw_message, dict) else {}
            if not message:
                result.dropped_invalid += 1
                continue
            direction = message.get("message_type")
            if direction == 2:
                continue
            if _group_message(message):
                result.dropped_group += 1
                continue
            sender = message.get("from_user_id")
            if not isinstance(sender, str) or not sender:
                result.dropped_invalid += 1
                continue
            if not owner_ids or sender not in owner_ids:
                result.dropped_unlisted += 1
                log.warning(
                    "dropped message from non-whitelisted sender %s",
                    _masked_user(sender),
                )
                continue
            message_id = _message_id(message)
            if not message_id:
                result.dropped_invalid += 1
                continue
            if message_id in self.seen or message_id in batch_seen:
                context_token = message.get("context_token")
                if isinstance(context_token, str) and context_token:
                    self.contexts.set_context(sender, context_token)
                result.dropped_duplicate += 1
                continue
            batch_seen.add(message_id)
            if str(message.get("message_id") or "").strip() != message_id:
                message = dict(message)
                message["message_id"] = message_id
            added, persisted_id = self.inbox.enqueue(message, sender)
            queued_ids.append(persisted_id)
            context_token = message.get("context_token")
            if isinstance(context_token, str) and context_token:
                self.contexts.set_context(sender, context_token)
            if added:
                result.queued.append(
                    {
                        "id": persisted_id,
                        "owner_id": sender,
                        "context_token": context_token
                        if isinstance(context_token, str)
                        else "",
                    }
                )
                if on_queued is not None:
                    on_queued(result.queued[-1])
        if queued_ids:
            self.seen.extend(queued_ids)
            self.seen.save()
        if fetch.next_cursor != self._persisted_cursor or fetch.raw_messages:
            self._save_cursor(fetch.next_cursor)
            self._persisted_cursor = fetch.next_cursor
            result.updated_cursor = True
        return result

    async def poll_once(self, owner_ids: frozenset[str]) -> PollCommit:
        fetch = await self.fetch_once()
        try:
            return self.process_fetch(fetch, owner_ids)
        except BaseException:
            self.rollback_uncommitted_cursor()
            raise


def load_ilink_session(state_dir: Path) -> Optional[IlinkSession]:
    path = state_dir / "wechat" / "session.json"
    ensure_private_file(path)
    data = read_json(path, None)
    if not isinstance(data, dict):
        return None
    return IlinkSession.from_dict(data)

