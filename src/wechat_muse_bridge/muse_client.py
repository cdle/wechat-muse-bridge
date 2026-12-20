"""Muse account credentials, VM lookup, token refresh, and event streaming."""

from __future__ import annotations

import asyncio
import base64
import contextlib
import hashlib
import json
import logging
import os
import re
import tempfile
import time
import uuid
from dataclasses import dataclass, replace
from pathlib import Path
from typing import (
    Any,
    AsyncIterator,
    Awaitable,
    Callable,
    Dict,
    List,
    Mapping,
    Optional,
    Sequence,
    Tuple,
)
from urllib.parse import unquote, urlsplit

import httpx
from musegadget import __version__ as MUSEGADGET_VERSION
from musegadget.link_client import DeviceDescription, LinkSession
from musegadget.noise import Header

from . import __version__
from .device_tools import DeviceToolExecutor
from .storage import (
    atomic_write_json,
    ensure_private_dir,
    ensure_private_file,
    read_json,
)

log = logging.getLogger(__name__)

DEFAULT_API_URL = "https://api.muse.ai"
DEFAULT_NOISE_HOST = "hatch.metaaivm.com"
ALLOWED_API_URLS = frozenset({DEFAULT_API_URL, "https://hatch-api.meta.ai"})
ALLOWED_NOISE_HOSTS = frozenset({DEFAULT_NOISE_HOST})
MUSE_SESSION_PATH = "/chat/stream"
MUSE_SUBSCRIBE_PATH = "/chat/subscribe"
IMAGE_MIME_TYPES = frozenset({"image/jpeg", "image/png", "image/gif", "image/webp"})
MAX_IMAGE_BYTES = 2 * 1024 * 1024
MAX_REQUEST_BYTES = 4 * 1024 * 1024
MAX_EVENT_LINE_BYTES = 256 * 1024
TOKEN_REFRESH_AGE_S = 3 * 3600
REQUEST_TIMEOUT_S = 60.0
HANDSHAKE_TIMEOUT_S = 20.0
SUBSCRIBE_TIMEOUT_S = 30.0
HTTP_TIMEOUT_S = 15.0
REFRESH_UNCERTAIN_BACKOFF_S = 30.0
REFRESH_RETRY_INTERVAL_S = 300.0
TUNNEL_MEDIA_TIMEOUT_S = 60.0
TUNNEL_MEDIA_STREAM_BUFFER_BYTES = 1024 * 1024
TUNNEL_MEDIA_QUERY_MAX_BYTES = 8192
TUNNEL_MEDIA_TARGET_MAX_CHARS = 16 * 1024

MAC_RE = re.compile(r"[0-9a-f]{2}(?::[0-9a-f]{2}){5}")
NODE_ID_RE = re.compile(r"[a-z]{1,32}-[0-9a-f]{6}")
DEVICE_ID_RE = re.compile(r"[A-Za-z0-9_-]{1,64}")


class MuseError(RuntimeError):
    pass


class MuseCredentialsError(MuseError):
    pass


class MuseHttpError(MuseError):
    def __init__(self, status: int, path: str) -> None:
        super().__init__(f"Muse {path} returned HTTP {status}")
        self.status = status
        self.path = path


class MuseProtocolError(MuseError):
    pass


class MuseAuthError(MuseError):
    pass


class MuseUnavailable(MuseError):
    pass


class MuseValidationError(MuseError):
    pass


class MuseSendRejected(MuseError):
    def __init__(self, status: Optional[int]) -> None:
        super().__init__(f"Muse rejected message with HTTP {status}")
        self.status = status


class MuseSendUncertain(MuseError):
    pass


class MuseTunnelMediaError(MuseError):
    def __init__(
        self,
        message: str,
        *,
        status: Optional[int] = None,
        primary_status: Optional[int] = None,
        fallback_status: Optional[int] = None,
        primary_error: Optional[str] = None,
        fallback_error: Optional[str] = None,
    ) -> None:
        super().__init__(message)
        self.status = status
        self.primary_status = primary_status
        self.fallback_status = fallback_status
        self.primary_error = primary_error
        self.fallback_error = fallback_error


@dataclass(frozen=True)
class MuseImage:
    data: bytes
    mime_type: str
    filename: str


@dataclass(frozen=True)
class MuseAck:
    message_id: str
    session_id: str
    raw: Mapping[str, Any]


@dataclass(frozen=True)
class MuseTunnelMedia:
    path: Path
    mime_type: str
    size: int
    host: str
    via: str = "gadget"


@dataclass(frozen=True)
class MuseCredentials:
    directory: Path
    access_token: str
    refresh_token: str
    device_id: str
    identity_mac: str
    sdk_token: Optional[str]
    sdk_token_hint: Optional[str]
    api_url: str
    noise_host: str
    saved_at: float
    preferred_vm_id: Optional[str]

    def refreshed(self, access_token: str, refresh_token: str, saved_at: float) -> "MuseCredentials":
        return MuseCredentials(
            directory=self.directory,
            access_token=access_token,
            refresh_token=refresh_token,
            device_id=self.device_id,
            identity_mac=self.identity_mac,
            sdk_token=self.sdk_token,
            sdk_token_hint=self.sdk_token_hint,
            api_url=self.api_url,
            noise_host=self.noise_host,
            saved_at=saved_at,
            preferred_vm_id=self.preferred_vm_id,
        )


@dataclass(frozen=True)
class MuseVM:
    vm_id: str
    name: str
    ws_url: str
    auth_token: str
    is_default: bool


def _require_dict(value: Any, label: str) -> Dict[str, Any]:
    if not isinstance(value, dict):
        raise MuseCredentialsError(f"{label} must be a JSON object")
    return value


def _require_string(value: Any, label: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise MuseCredentialsError(f"{label} is missing")
    return value.strip()


def _allowed_api_url(value: Any) -> str:
    if isinstance(value, str) and value.strip() in ALLOWED_API_URLS:
        return value.strip().rstrip("/")
    if isinstance(value, str) and value.strip():
        log.warning("saved Muse API host is not allowed; using the default")
    return DEFAULT_API_URL


def _allowed_noise_host(value: Any) -> str:
    if isinstance(value, str) and value.strip() in ALLOWED_NOISE_HOSTS:
        return value.strip()
    if isinstance(value, str) and value.strip():
        log.warning("saved Muse Noise host is not allowed; using the default")
    return DEFAULT_NOISE_HOST


def _valid_device_id(value: Any) -> Optional[str]:
    if isinstance(value, str) and DEVICE_ID_RE.fullmatch(value):
        return value
    return None


def load_credentials(directory: Path) -> MuseCredentials:
    identity_path = directory / "identity.json"
    pairing_path = directory / "pairing.json"
    sdk_path = directory / "sdk_token"
    for path in (identity_path, pairing_path, sdk_path):
        ensure_private_file(path)
    identity_raw = read_json(identity_path, None)
    pairing_raw = read_json(pairing_path, None)
    if identity_raw is None or pairing_raw is None:
        raise MuseCredentialsError("Muse credentials are incomplete; run the pair command")
    identity = _require_dict(identity_raw, "identity.json")
    pairing = _require_dict(pairing_raw, "pairing.json")
    mac = _require_string(identity.get("mac"), "identity MAC").lower()
    if not MAC_RE.fullmatch(mac):
        raise MuseCredentialsError("identity MAC is invalid")
    access_token = _require_string(pairing.get("access_token"), "Muse access token")
    refresh_token = _require_string(pairing.get("refresh_token"), "Muse refresh token")
    stored_node_id = _valid_device_id(pairing.get("node_id"))
    device_id = stored_node_id or ("gadget-" + mac.replace(":", "")[-6:])
    try:
        sdk_token = sdk_path.read_text(encoding="utf-8").strip() or None
    except FileNotFoundError:
        sdk_token = None
    sdk_token_hint = pairing.get("sdk_token_hint")
    if not isinstance(sdk_token_hint, str) or len(sdk_token_hint) != 12:
        sdk_token_hint = None
    if sdk_token_hint and sdk_token and sdk_token_hint != sdk_token[:12]:
        log.warning(
            "sdk_token differs from the token used for pairing; re-pair after changing it"
        )
    saved_at_raw = pairing.get("access_token_saved_at", 0)
    saved_at = (
        float(saved_at_raw)
        if isinstance(saved_at_raw, (int, float)) and saved_at_raw >= 0
        else 0.0
    )
    preferred = pairing.get("preferred_vm_id")
    preferred_vm_id = (
        preferred
        if isinstance(preferred, str)
        and 0 < len(preferred) <= 64
        and all("!" <= character <= "~" for character in preferred)
        else None
    )
    return MuseCredentials(
        directory=directory,
        access_token=access_token,
        refresh_token=refresh_token,
        device_id=device_id,
        identity_mac=mac,
        sdk_token=sdk_token,
        sdk_token_hint=sdk_token_hint,
        api_url=_allowed_api_url(pairing.get("api_url_v2")),
        noise_host=_allowed_noise_host(pairing.get("noise_host")),
        saved_at=saved_at,
        preferred_vm_id=preferred_vm_id,
    )


def save_rotated_credentials(
    old: MuseCredentials,
    access_token: str,
    refresh_token: str,
    saved_at: float,
) -> None:
    path = old.directory / "pairing.json"
    current = read_json(path, None)
    if not isinstance(current, dict):
        raise MuseCredentialsError("pairing.json disappeared during token refresh")
    current_access = current.get("access_token")
    current_refresh = current.get("refresh_token")
    if current_access == access_token and current_refresh == refresh_token:
        return
    if current_access != old.access_token or current_refresh != old.refresh_token:
        raise MuseCredentialsError("pairing changed during token refresh")
    updated = dict(current)
    updated["access_token"] = access_token
    updated["refresh_token"] = refresh_token
    updated["token_type"] = "device"
    updated["access_token_saved_at"] = int(saved_at)
    atomic_write_json(path, updated)


def vm_session_id(entry: Mapping[str, Any]) -> str:
    explicit = entry.get("vm_id")
    if isinstance(explicit, str) and explicit.strip():
        return explicit.strip()
    url = entry.get("vm_ws_url") or entry.get("vm_url")
    if not isinstance(url, str) or "://" not in url:
        return ""
    host = url.split("://", 1)[1].split("/", 1)[0]
    label, dot, _ = host.partition(".")
    if dot and re.fullmatch(r"[A-Za-z0-9-]+", label):
        return label
    return ""


def redacted_identifier(value: str, prefix: int = 8) -> str:
    safe = re.sub(r"[^a-zA-Z0-9_-]", "", value)
    if not safe:
        return "unknown"
    if len(safe) <= prefix:
        return safe[: max(1, prefix // 2)] + "..."
    return safe[:prefix] + "..."


def select_vm(
    vms: Sequence[MuseVM],
    *,
    forced_vm_id: Optional[str] = None,
    preferred_vm_id: Optional[str] = None,
) -> MuseVM:
    if forced_vm_id:
        for vm in vms:
            if vm.vm_id == forced_vm_id:
                return vm
        raise MuseError("configured MUSE_VM_ID was not found")
    if preferred_vm_id:
        for vm in vms:
            if vm.vm_id == preferred_vm_id:
                return vm
    for vm in vms:
        if vm.is_default:
            return vm
    if not vms:
        raise MuseError("Muse returned no available VM")
    return vms[0]


class MuseAccount:
    def __init__(
        self,
        credentials_dir: Path,
        *,
        client: Optional[httpx.AsyncClient] = None,
        credentials: Optional[MuseCredentials] = None,
        clock: Callable[[], float] = time.time,
        user_agent: str = "",
    ) -> None:
        self.credentials_dir = credentials_dir
        self._credentials = credentials or load_credentials(credentials_dir)
        self._clock = clock
        self._user_agent = user_agent or (
            f"wechat-muse-bridge/{__version__} musegadget/{MUSEGADGET_VERSION}"
        )
        self._owns_client = client is None
        self._client = client or httpx.AsyncClient(
            timeout=HTTP_TIMEOUT_S,
            follow_redirects=False,
        )
        self._refresh_lock = asyncio.Lock()
        self._uncertain_refresh_hash: Optional[str] = None
        self._uncertain_refresh_at = 0.0
        self._last_refresh_at: Optional[float] = None
        self._refresh_refused = False

    @property
    def credentials(self) -> MuseCredentials:
        return self._credentials

    async def close(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    @staticmethod
    def _token_hash(token: str) -> str:
        return hashlib.sha256(token.encode("utf-8")).hexdigest()

    async def _call(
        self,
        method: str,
        path: str,
        *,
        bearer: str,
        body: Optional[Mapping[str, Any]] = None,
    ) -> Dict[str, Any]:
        headers = {
            "Authorization": f"Bearer {bearer}",
            "X-API-Version": "1.0.0",
            "User-Agent": self._user_agent,
        }
        url = self._credentials.api_url.rstrip("/") + path
        content = None
        if body is not None:
            headers["Content-Type"] = "application/json"
            content = json.dumps(
                body, ensure_ascii=False, separators=(",", ":")
            ).encode("utf-8")
        response = await self._client.request(
            method,
            url,
            headers=headers,
            content=content,
            timeout=HTTP_TIMEOUT_S,
            follow_redirects=False,
        )
        if response.status_code >= 400:
            raise MuseHttpError(response.status_code, path)
        try:
            decoded = json.loads(response.content)
        except (ValueError, UnicodeError, RecursionError) as exc:
            raise MuseProtocolError(f"Muse {path} returned invalid JSON") from exc
        if not isinstance(decoded, dict):
            raise MuseProtocolError(f"Muse {path} returned a non-object response")
        return decoded

    async def refresh(
        self,
        *,
        stale_refresh_token: Optional[str] = None,
    ) -> MuseCredentials:
        async with self._refresh_lock:
            current = self._credentials
            if self._refresh_refused:
                raise MuseAuthError("Muse rejected the refresh token; pair again")
            if stale_refresh_token and current.refresh_token != stale_refresh_token:
                return current
            token_hash = self._token_hash(current.refresh_token)
            if (
                self._uncertain_refresh_hash == token_hash
                and self._clock() - self._uncertain_refresh_at
                < REFRESH_UNCERTAIN_BACKOFF_S
            ):
                raise MuseAuthError("token refresh outcome is still uncertain")
            raw_refresh = current.refresh_token.rsplit(":", 1)[-1]
            body: Dict[str, Any] = {"device_id": current.device_id}
            if current.sdk_token:
                body["sdk_token"] = current.sdk_token
            try:
                response = await self._client.request(
                    "POST",
                    current.api_url.rstrip("/") + "/device_token/refresh",
                    headers={
                        "Authorization": f"Bearer hatch_refresh:{raw_refresh}",
                        "Content-Type": "application/json",
                        "X-API-Version": "1.0.0",
                        "User-Agent": self._user_agent,
                    },
                    content=json.dumps(
                        body, ensure_ascii=False, separators=(",", ":")
                    ).encode("utf-8"),
                    timeout=HTTP_TIMEOUT_S,
                    follow_redirects=False,
                )
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                self._uncertain_refresh_hash = token_hash
                self._uncertain_refresh_at = self._clock()
                raise MuseAuthError("token refresh did not receive an answer") from exc
            if response.status_code == 401:
                self._refresh_refused = True
                raise MuseAuthError("Muse rejected the refresh token; pair again")
            if response.status_code >= 400:
                if response.status_code >= 500:
                    self._uncertain_refresh_hash = token_hash
                    self._uncertain_refresh_at = self._clock()
                raise MuseHttpError(response.status_code, "/device_token/refresh")
            try:
                decoded = json.loads(response.content)
            except (ValueError, UnicodeError, RecursionError) as exc:
                self._uncertain_refresh_hash = token_hash
                self._uncertain_refresh_at = self._clock()
                raise MuseAuthError("token refresh returned invalid JSON") from exc
            if not isinstance(decoded, dict):
                raise MuseAuthError("token refresh returned an invalid response")
            payload = decoded.get("payload")
            source = payload if isinstance(payload, dict) else decoded
            access_token = source.get("access_token")
            refresh_token = source.get("refresh_token")
            if not isinstance(access_token, str) or not access_token:
                raise MuseAuthError("token refresh omitted access_token")
            if not isinstance(refresh_token, str) or not refresh_token:
                raise MuseAuthError("token refresh omitted refresh_token")
            saved_at = self._clock()
            save_rotated_credentials(current, access_token, refresh_token, saved_at)
            self._credentials = current.refreshed(access_token, refresh_token, saved_at)
            self._uncertain_refresh_hash = None
            self._last_refresh_at = self._clock()
            log.info("Muse device credentials rotated")
            return self._credentials

    async def list_vms(self) -> List[MuseVM]:
        current = self._credentials
        if (
            current.saved_at > 0
            and self._clock() - current.saved_at >= TOKEN_REFRESH_AGE_S
        ):
            current = await self.refresh(stale_refresh_token=current.refresh_token)
        try:
            decoded = await self._call(
                "GET", "/fetch_vms", bearer=current.access_token
            )
        except MuseHttpError as exc:
            if exc.status != 401:
                raise
            if self._last_refresh_at is not None and (
                self._clock() - self._last_refresh_at
                < REFRESH_RETRY_INTERVAL_S
            ):
                raise MuseAuthError(
                    "Muse access token was rejected after a recent refresh"
                ) from exc
            current = await self.refresh(stale_refresh_token=current.refresh_token)
            decoded = await self._call(
                "GET", "/fetch_vms", bearer=current.access_token
            )
        raw_vms = decoded.get("vm_list")
        if not isinstance(raw_vms, list):
            raise MuseProtocolError("Muse /fetch_vms response omitted vm_list")
        vms: List[MuseVM] = []
        for raw_entry in raw_vms:
            if not isinstance(raw_entry, dict):
                continue
            vm_id = vm_session_id(raw_entry)
            ws_url = raw_entry.get("vm_ws_url") or raw_entry.get("vm_url")
            auth_token = raw_entry.get("vm_auth_token")
            if (
                not vm_id
                or not isinstance(ws_url, str)
                or not ws_url
                or not isinstance(auth_token, str)
                or not auth_token
            ):
                continue
            name = raw_entry.get("vm_name")
            vms.append(
                MuseVM(
                    vm_id=vm_id,
                    name=name if isinstance(name, str) else "",
                    ws_url=ws_url,
                    auth_token=auth_token,
                    is_default=raw_entry.get("default") is True,
                )
            )
        return vms


@dataclass(frozen=True)
class DecodedEvent:
    event: str
    payload: Dict[str, Any]
    raw: Dict[str, Any]
    seq: Optional[int]


class NdjsonEventDecoder:
    def __init__(self, max_line_bytes: int = MAX_EVENT_LINE_BYTES) -> None:
        self.max_line_bytes = max_line_bytes
        self._buffer = bytearray()
        self._last_seq = 0

    def _parse_line(self, raw_line: bytes) -> Optional[DecodedEvent]:
        line = raw_line.strip()
        if not line:
            return None
        try:
            decoded = json.loads(line.decode("utf-8"))
        except (UnicodeDecodeError, ValueError, RecursionError):
            log.warning("dropped malformed Muse event line")
            return None
        if not isinstance(decoded, dict) or decoded.get("type") != "event":
            return None
        name = decoded.get("event")
        if not isinstance(name, str) or not name:
            log.warning("dropped Muse event without a name")
            return None
        payload = decoded.get("payload")
        if not isinstance(payload, dict):
            payload = {}
        seq_value = decoded.get("seq")
        seq = (
            seq_value
            if isinstance(seq_value, int) and not isinstance(seq_value, bool) and seq_value > 0
            else None
        )
        if seq is not None:
            if seq <= self._last_seq:
                return None
            self._last_seq = seq
        return DecodedEvent(event=name, payload=payload, raw=decoded, seq=seq)

    def feed(self, chunk: bytes) -> List[DecodedEvent]:
        self._buffer.extend(chunk)
        events: List[DecodedEvent] = []
        while True:
            newline = self._buffer.find(b"\n")
            if newline < 0:
                break
            line = bytes(self._buffer[:newline])
            del self._buffer[: newline + 1]
            event = self._parse_line(line)
            if event is not None:
                events.append(event)
            if len(self._buffer) > self.max_line_bytes:
                raise MuseProtocolError("Muse chat event exceeds line limit")
        if len(self._buffer) > self.max_line_bytes:
            raise MuseProtocolError("Muse chat event exceeds line limit")
        return events

    def flush(self) -> List[DecodedEvent]:
        if not self._buffer:
            return []
        line = bytes(self._buffer)
        self._buffer.clear()
        if len(line) > self.max_line_bytes:
            raise MuseProtocolError("Muse chat event exceeds line limit")
        event = self._parse_line(line)
        return [event] if event is not None else []


def build_chat_body(
    *,
    text: str,
    images: Sequence[MuseImage],
    session_id: str,
    device_id: Optional[str],
) -> Dict[str, Any]:
    if not isinstance(text, str):
        raise MuseValidationError("message text must be a string")
    if not session_id:
        raise MuseValidationError("session_id must not be empty")
    if not text.strip() and not images:
        raise MuseValidationError("message must contain text or an image")
    items: List[Dict[str, Any]] = []
    if text.strip():
        items.append({"type": "text", "text": text})
    for image in images:
        if not image.data:
            raise MuseValidationError("image data must not be empty")
        if len(image.data) > MAX_IMAGE_BYTES:
            raise MuseValidationError("each image must be 2 MiB or less")
        if image.mime_type not in IMAGE_MIME_TYPES:
            raise MuseValidationError("images must be JPEG, PNG, GIF, or WebP")
        if not image.filename.strip():
            raise MuseValidationError("image filename must not be empty")
        items.append(
            {
                "type": "image",
                "mime_type": image.mime_type,
                "filename": image.filename,
                "data_base64": base64.b64encode(image.data).decode("ascii"),
            }
        )
    body: Dict[str, Any] = {
        "message": text,
        "output_modality": "text",
        "session_id": session_id,
    }
    if device_id:
        body["device_id"] = device_id
    if items:
        body["items"] = items
    encoded = json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    if len(encoded) > MAX_REQUEST_BYTES:
        raise MuseValidationError("Muse request exceeds 4 MiB")
    return body


def owned_vm_media_path(url: str, vm_id: Optional[str]) -> Optional[str]:
    """Return the canonical tunnel target, including the original query."""
    if not isinstance(url, str) or not isinstance(vm_id, str):
        return None
    normalized_vm = vm_id.strip().lower()
    if not re.fullmatch(r"[a-z0-9_-]{1,128}", normalized_vm):
        return None
    try:
        parts = urlsplit(url)
        port = parts.port
    except ValueError:
        return None
    if parts.scheme != "https":
        return None
    if "@" in parts.netloc or parts.username is not None or parts.password is not None:
        return None
    if port not in (None, 443):
        return None
    expected_host = f"{normalized_vm}.metaaivm.com"
    host = (parts.hostname or "").lower().rstrip(".")
    if host != expected_host:
        return None
    raw_path = parts.path or ""
    if not raw_path.startswith("/media/"):
        return None
    try:
        decoded = unquote(raw_path, errors="strict")
    except (UnicodeDecodeError, ValueError):
        return None
    if (
        len(decoded) > 4096
        or not decoded.startswith("/media/")
        or decoded == "/media/"
        or "%" in decoded
        or "\\" in decoded
        or any(character.isspace() or ord(character) < 0x20 or ord(character) == 0x7F for character in decoded)
    ):
        return None
    segments = decoded.split("/")
    if any(segment in {"", ".", ".."} for segment in segments[1:]):
        return None
    raw_query = parts.query or ""
    if len(raw_query.encode("utf-8")) > TUNNEL_MEDIA_QUERY_MAX_BYTES:
        return None
    if any(
        ord(character) <= 0x20
        or ord(character) == 0x7F
        or character in {"\\", "#"}
        for character in raw_query
    ):
        return None
    target = decoded + (f"?{raw_query}" if raw_query else "")
    if len(target) > TUNNEL_MEDIA_TARGET_MAX_CHARS:
        return None
    return target


def _tunnel_error_status(exc: BaseException) -> Optional[int]:
    raw = getattr(exc, "status", None)
    if isinstance(raw, int) and not isinstance(raw, bool):
        return raw
    return None


async def download_tunnel_media_from_session(
    session: Any,
    *,
    url: str,
    vm_id: Optional[str],
    destination_dir: Path,
    max_bytes: int,
    timeout_s: float = TUNNEL_MEDIA_TIMEOUT_S,
    via: str = "gadget",
) -> MuseTunnelMedia:
    path = owned_vm_media_path(url, vm_id)
    if path is None:
        raise MuseTunnelMediaError("media URL is not owned by the current VM")
    if session is None:
        raise MuseTunnelMediaError("Muse tunnel is not connected")
    if max_bytes <= 0 or timeout_s <= 0:
        raise ValueError("tunnel media limits must be positive")

    host = f"{str(vm_id or '').strip().lower()}.metaaivm.com"
    ensure_private_dir(destination_dir)
    descriptor, raw_path = tempfile.mkstemp(
        prefix=".muse-tunnel-",
        suffix=".part",
        dir=str(destination_dir),
    )
    temporary = Path(raw_path)
    os.fchmod(descriptor, 0o600)
    handle = None
    try:
        handle = os.fdopen(descriptor, "wb")
        descriptor = -1
        with handle as output:
            async def consume() -> Tuple[int, str]:
                async with session.stream_http(
                    "GET",
                    path,
                    headers=[
                        Header("Accept", "*/*"),
                        Header("Accept-Encoding", "identity"),
                    ],
                    max_buffer_bytes=TUNNEL_MEDIA_STREAM_BUFFER_BYTES,
                ) as stream:
                    if stream.status != 200:
                        raise MuseTunnelMediaError(
                            "tunnel media request was rejected",
                            status=stream.status,
                        )
                    header_values: Dict[str, str] = {}
                    for header in getattr(stream, "headers", ()) or ():
                        key = getattr(header, "key", "")
                        value = getattr(header, "value", "")
                        if isinstance(key, str) and isinstance(value, str):
                            header_values[key.lower()] = value
                    content_type = (
                        header_values.get("content-type", "")
                        .split(";", 1)[0]
                        .strip()
                        or "application/octet-stream"
                    )
                    declared_text = header_values.get("content-length", "").strip()
                    declared = int(declared_text) if declared_text.isdigit() else None
                    if declared is not None and declared > max_bytes:
                        raise MuseTunnelMediaError("tunnel media exceeds size limit")
                    total = 0
                    async for chunk in stream:
                        if not chunk:
                            continue
                        total += len(chunk)
                        if total > max_bytes:
                            raise MuseTunnelMediaError("tunnel media exceeds size limit")
                        output.write(chunk)
                    if declared is not None and total != declared:
                        raise MuseTunnelMediaError("tunnel media body was incomplete")
                    if total == 0:
                        raise MuseTunnelMediaError("tunnel media is empty")
                    return total, content_type

            total, mime_type = await asyncio.wait_for(
                consume(),
                timeout=timeout_s,
            )
            output.flush()
            os.fsync(output.fileno())
        return MuseTunnelMedia(
            path=temporary,
            mime_type=mime_type,
            size=total,
            host=host,
            via=via,
        )
    except BaseException:
        if descriptor >= 0:
            with contextlib.suppress(OSError):
                os.close(descriptor)
        if handle is not None and not handle.closed:
            with contextlib.suppress(OSError):
                handle.close()
        with contextlib.suppress(OSError):
            temporary.unlink()
        raise


def build_gadget_session(
    credentials: MuseCredentials,
    vm: MuseVM,
    *,
    device_tools: Optional[DeviceToolExecutor] = None,
) -> LinkSession:
    commands = device_tools.specs() if device_tools is not None else {}

    def run_command(
        command: str,
        params: Dict[str, Any],
        timeout_ms: Optional[int],
    ) -> Dict[str, Any]:
        if device_tools is None:
            return {
                "ok": False,
                "error": "device commands are disabled in wechat-muse-bridge",
            }
        return device_tools.run(command, params, timeout_ms)

    device = DeviceDescription(
        node_id=credentials.device_id,
        display_name="wechat-muse-bridge",
        version=__version__,
        commands=commands,
        model_id="muse-gadget-linux",
        model_name="WeChat Muse Bridge",
    )
    return LinkSession(
        noise_host=credentials.noise_host,
        vm_id=vm.vm_id,
        vm_auth_token=vm.auth_token,
        device=device,
        run_command=run_command,
        register_device=device_tools is not None,
    )


class MuseBackend:
    name = "unknown"
    app_id = "musegadget"
    device_id: Optional[str] = None
    preferred_vm_id: Optional[str] = None

    async def start(self) -> None:
        return None

    async def list_vms(self) -> Sequence[MuseVM]:
        raise NotImplementedError

    async def create_session(self, vm: MuseVM) -> Any:
        raise NotImplementedError

    async def wait_session_ready(self, session: Any) -> None:
        await session.wait_transport_ready(HANDSHAKE_TIMEOUT_S)

    async def close(self) -> None:
        return None

    def reset_session_credentials(self) -> None:
        return None

    def health(self) -> Mapping[str, Any]:
        return {}


class GadgetMuseBackend(MuseBackend):
    name = "gadget"
    app_id = "musegadget"

    def __init__(
        self,
        credentials_dir: Path,
        *,
        account_factory: Optional[Callable[[], MuseAccount]] = None,
        session_factory: Optional[
            Callable[[MuseCredentials, MuseVM], Any]
        ] = None,
        device_tools: Optional[DeviceToolExecutor] = None,
    ) -> None:
        self._credentials_dir = credentials_dir
        self._account_factory = account_factory or (
            lambda: MuseAccount(credentials_dir)
        )
        self._device_tools = device_tools
        if session_factory is None:
            self._session_factory = lambda creds, vm: build_gadget_session(
                creds,
                vm,
                device_tools=device_tools,
            )
        else:
            self._session_factory = session_factory
        self._account: Optional[MuseAccount] = None

    @property
    def credentials(self) -> Optional[MuseCredentials]:
        if self._account is None:
            return None
        return getattr(self._account, "credentials", None)

    @property
    def device_id(self) -> Optional[str]:
        current = self.credentials
        return current.device_id if current is not None else None

    @property
    def preferred_vm_id(self) -> Optional[str]:
        current = self.credentials
        return current.preferred_vm_id if current is not None else None

    async def _get_account(self) -> MuseAccount:
        if self._account is None:
            self._account = self._account_factory()
        return self._account

    async def list_vms(self) -> Sequence[MuseVM]:
        account = await self._get_account()
        return await account.list_vms()

    async def create_session(self, vm: MuseVM) -> Any:
        account = await self._get_account()
        return self._session_factory(account.credentials, vm)

    async def wait_session_ready(self, session: Any) -> None:
        if self._device_tools is not None:
            wait_registered = getattr(session, "wait_registered", None)
            if callable(wait_registered):
                await wait_registered(HANDSHAKE_TIMEOUT_S)
                return
        await session.wait_transport_ready(HANDSHAKE_TIMEOUT_S)

    async def close(self) -> None:
        if self._account is not None:
            await self._account.close()
            self._account = None

    def health(self) -> Mapping[str, Any]:
        return {
            "muse_backend": self.name,
            "muse_auth_state": "paired" if self.device_id else "not_loaded",
            "muse_backend_degraded": False,
        }


class MuseClient:
    def __init__(
        self,
        *,
        credentials_dir: Path,
        session_id: str,
        vm_id: Optional[str] = None,
        backend: Optional[MuseBackend] = None,
        media_fallback: Optional[Any] = None,
        account_factory: Optional[Callable[[], MuseAccount]] = None,
        session_factory: Optional[Callable[[MuseCredentials, MuseVM], Any]] = None,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        clock: Callable[[], float] = time.monotonic,
        reconnect_base_s: float = 2.0,
        reconnect_max_s: float = 60.0,
        healthy_session_s: float = 30.0,
    ) -> None:
        self.credentials_dir = credentials_dir
        self.session_id = session_id
        self.vm_id = vm_id
        self._backend = backend or GadgetMuseBackend(
            credentials_dir,
            account_factory=account_factory,
            session_factory=session_factory,
        )
        self._media_fallback = media_fallback
        self._media_fallback_start_attempted = False
        self._sleep = sleep
        self._clock = clock
        self._reconnect_base_s = reconnect_base_s
        self._reconnect_max_s = reconnect_max_s
        self._healthy_session_s = healthy_session_s
        self._stop = asyncio.Event()
        self._connected = asyncio.Event()
        self._session: Any = None
        self._credentials: Optional[MuseCredentials] = None
        self._local_stop: Optional[asyncio.Event] = None
        self.connected = False
        self.status = "starting"
        self.last_error: Optional[str] = None
        self.reconnect_count = 0
        self.vm_id_current: Optional[str] = None
        self.vm_name_current: Optional[str] = None
        self.device_id_current: Optional[str] = None
        self.connected_at: Optional[float] = None

    @staticmethod
    def _default_session(
        credentials: MuseCredentials,
        vm: MuseVM,
    ) -> LinkSession:
        return build_gadget_session(credentials, vm)

    async def wait_connected(self, timeout: Optional[float] = None) -> None:
        if timeout is None:
            await self._connected.wait()
        else:
            await asyncio.wait_for(self._connected.wait(), timeout)

    async def _ensure_media_fallback_started(self) -> None:
        fallback = self._media_fallback
        if fallback is None or self._media_fallback_start_attempted:
            return
        self._media_fallback_start_attempted = True
        start = getattr(fallback, "start", None)
        if not callable(start):
            return
        try:
            await start()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.warning(
                "Muse cookie media fallback could not start (%s); gadget primary remains active",
                type(exc).__name__,
            )

    def stop(self) -> None:
        self._stop.set()
        if self._local_stop is not None:
            self._local_stop.set()

    def _set_disconnected(self, status: str, error_name: Optional[str] = None) -> None:
        self.connected = False
        self.connected_at = None
        self._connected.clear()
        if (
            status == "disconnected"
            and self._backend.health().get("muse_backend_degraded") is True
        ):
            status = "degraded"
        self.status = status
        if error_name is not None:
            self.last_error = error_name

    def _set_connected(self, vm: MuseVM) -> None:
        self.connected = True
        self.connected_at = time.monotonic()
        self.status = "connected"
        self.last_error = None
        self.vm_id_current = vm.vm_id
        self.vm_name_current = vm.name
        self._connected.set()

    async def _connect_once(
        self,
    ) -> Tuple[Any, MuseVM, asyncio.Event, Any, asyncio.Task]:
        await self._ensure_media_fallback_started()
        await self._backend.start()
        vms = await self._backend.list_vms()
        vm = select_vm(
            vms,
            forced_vm_id=self.vm_id,
            preferred_vm_id=self._backend.preferred_vm_id,
        )
        if self._backend.name == "web":
            log.info(
                "Muse web selected VM (candidates=%d, id_prefix=%s)",
                len(vms),
                redacted_identifier(vm.vm_id, 8),
            )
        session = await self._backend.create_session(vm)
        local_stop = asyncio.Event()
        session_task = asyncio.create_task(session.run(local_stop))

        async def wait_session() -> None:
            outcome = await asyncio.shield(session_task)
            raise ConnectionError(f"Muse session ended ({getattr(outcome, 'value', outcome)})")

        waiter = asyncio.create_task(wait_session())
        try:
            transport_waiter = asyncio.create_task(
                self._backend.wait_session_ready(session)
            )
            done, pending = await asyncio.wait(
                {transport_waiter, waiter},
                timeout=HANDSHAKE_TIMEOUT_S + 1.0,
                return_when=asyncio.FIRST_COMPLETED,
            )
            for pending_task in pending:
                pending_task.cancel()
            if transport_waiter in done:
                transport_waiter.result()
            if waiter in done:
                waiter.result()
            if transport_waiter not in done or waiter.done():
                raise ConnectionError("Muse transport did not become ready")
        except BaseException:
            self._backend.reset_session_credentials()
            local_stop.set()
            if not session_task.done():
                session_task.cancel()
            with contextlib.suppress(BaseException):
                await asyncio.gather(session_task, return_exceptions=True)
            raise
        finally:
            waiter.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await waiter
        self._local_stop = local_stop
        self._session = session
        self._credentials = getattr(self._backend, "credentials", None)
        self.device_id_current = self._backend.device_id
        return self._backend, vm, local_stop, session, session_task

    async def events(self) -> AsyncIterator[Dict[str, Any]]:
        await self._ensure_media_fallback_started()
        failures = 0
        while not self._stop.is_set():
            session: Any = None
            local_stop: Optional[asyncio.Event] = None
            session_task: Optional[asyncio.Task] = None
            connected_at: Optional[float] = None
            try:
                _, vm, local_stop, session, session_task = await self._connect_once()
                self.status = "connecting"
                body = json.dumps(
                    {"session_id": self.session_id}, separators=(",", ":")
                ).encode("utf-8")
                async with session.stream_http(
                    "POST",
                    MUSE_SUBSCRIBE_PATH,
                    body,
                    headers=[
                        Header("Content-Type", "application/json"),
                        Header("Accept", "application/x-ndjson"),
                    ],
                    max_buffer_bytes=MAX_EVENT_LINE_BYTES * 2,
                ) as stream:
                    if not 200 <= stream.status < 300:
                        raise MuseHttpError(stream.status, MUSE_SUBSCRIBE_PATH)
                    connected_at = self._clock()
                    self._set_connected(vm)
                    decoder = NdjsonEventDecoder()
                    async for chunk in stream:
                        if self._stop.is_set():
                            break
                        for decoded in decoder.feed(chunk):
                            yield {
                                "type": "event",
                                "event": decoded.event,
                                "seq": decoded.seq,
                                "payload": decoded.payload,
                                "raw": decoded.raw,
                            }
                    for decoded in decoder.flush():
                        yield {
                            "type": "event",
                            "event": decoded.event,
                            "seq": decoded.seq,
                            "payload": decoded.payload,
                            "raw": decoded.raw,
                        }
                if not self._stop.is_set():
                    raise ConnectionError("Muse subscription ended")
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._set_disconnected("disconnected", type(exc).__name__)
                if not self._stop.is_set():
                    log.warning(
                        "Muse connection ended (%s); reconnecting",
                        type(exc).__name__,
                    )
            finally:
                if not self._stop.is_set():
                    self._set_disconnected("disconnected")
                else:
                    self._set_disconnected("stopped")
                if local_stop is not None:
                    local_stop.set()
                if session_task is not None:
                    if not session_task.done():
                        session_task.cancel()
                    with contextlib.suppress(BaseException):
                        await asyncio.gather(session_task, return_exceptions=True)
                self._session = None
                self._local_stop = None
            if self._stop.is_set():
                break
            if (
                connected_at is not None
                and self._clock() - connected_at >= self._healthy_session_s
            ):
                failures = 0
            delay = min(
                self._reconnect_base_s * (2 ** min(failures, 5)),
                self._reconnect_max_s,
            )
            failures += 1
            self.reconnect_count += 1
            log.info("Muse reconnect in %.0f seconds", delay)
            await self._sleep(delay)

    async def send_message(
        self,
        text: str,
        images: Sequence[MuseImage] = (),
        *,
        session_id: Optional[str] = None,
    ) -> MuseAck:
        chosen_session = session_id or self.session_id
        if chosen_session != self.session_id:
            raise MuseValidationError("session_id is fixed by MUSE_SESSION_ID")
        session = self._session
        credentials = self._credentials
        if not self._connected.is_set() or session is None:
            raise MuseUnavailable("Muse is not connected")
        device_id = self.device_id_current or (
            credentials.device_id if credentials is not None else None
        )
        try:
            body = build_chat_body(
                text=text,
                images=images,
                session_id=chosen_session,
                device_id=device_id,
            )
        except MuseValidationError:
            raise
        encoded = json.dumps(
            body, ensure_ascii=False, separators=(",", ":")
        ).encode("utf-8")
        headers = [
            Header("Content-Type", "application/json"),
            Header("x-request-id", str(uuid.uuid4())),
            Header("x-app-id", self._backend.app_id),
        ]
        try:
            result = await session.request(
                "POST",
                MUSE_SESSION_PATH,
                encoded,
                headers=headers,
                timeout=REQUEST_TIMEOUT_S,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            raise MuseSendUncertain("Muse send outcome is unknown") from exc
        if not isinstance(result, dict):
            raise MuseSendUncertain("Muse send returned an invalid result")
        if not result.get("ok"):
            raise MuseSendRejected(result.get("status"))
        response = result.get("response")
        source = response.get("result") if isinstance(response, dict) and isinstance(response.get("result"), dict) else response
        if not isinstance(source, dict):
            raise MuseSendUncertain("Muse did not acknowledge the message")
        message_id = source.get("message_id")
        if not isinstance(message_id, str) or not message_id:
            raise MuseSendUncertain("Muse acknowledgement omitted message_id")
        return MuseAck(
            message_id=message_id,
            session_id=chosen_session,
            raw=source,
        )

    def owns_tunnel_media_url(self, url: str) -> bool:
        return owned_vm_media_path(url, self.vm_id_current) is not None

    async def download_tunnel_media(
        self,
        url: str,
        *,
        destination_dir: Path,
        max_bytes: int,
        timeout_s: float = TUNNEL_MEDIA_TIMEOUT_S,
    ) -> MuseTunnelMedia:
        if owned_vm_media_path(url, self.vm_id_current) is None:
            raise MuseTunnelMediaError("media URL is not owned by the current VM")
        if max_bytes <= 0 or timeout_s <= 0:
            raise ValueError("tunnel media limits must be positive")

        session = self._session
        primary_via = (
            self.backend_name
            if self.backend_name in {"gadget", "web"}
            else "gadget"
        )
        primary_error: Optional[BaseException] = None
        if self.connected and session is not None and self._connected.is_set():
            try:
                return await download_tunnel_media_from_session(
                    session,
                    url=url,
                    vm_id=self.vm_id_current,
                    destination_dir=destination_dir,
                    max_bytes=max_bytes,
                    timeout_s=timeout_s,
                    via=primary_via,
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                primary_error = exc
        else:
            primary_error = MuseTunnelMediaError("Muse tunnel is not connected")

        fallback = self._media_fallback
        if fallback is None:
            raise primary_error

        primary_status = _tunnel_error_status(primary_error)
        log.debug(
            "Muse tunnel primary attempt failed; trying cookie fallback "
            "(status=%s, error=%s)",
            primary_status if primary_status is not None else "none",
            type(primary_error).__name__,
        )
        download = getattr(fallback, "download_tunnel_media", None)
        fallback_error: BaseException
        if not callable(download):
            fallback_error = MuseTunnelMediaError(
                "Muse cookie media fallback is unavailable"
            )
        else:
            try:
                result = await download(
                    url,
                    vm_id=self.vm_id_current,
                    destination_dir=destination_dir,
                    max_bytes=max_bytes,
                    timeout_s=timeout_s,
                )
                if isinstance(result, MuseTunnelMedia):
                    result = replace(result, via="web")
                log.info(
                    "Muse tunnel media delivered via cookie fallback "
                    "(status=200, primary_status=%s, primary_error=%s)",
                    primary_status if primary_status is not None else "none",
                    type(primary_error).__name__,
                )
                return result
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                fallback_error = exc

        fallback_status = _tunnel_error_status(fallback_error)
        raise MuseTunnelMediaError(
            "Muse tunnel media failed on gadget and cookie backends",
            status=primary_status,
            primary_status=primary_status,
            fallback_status=fallback_status,
            primary_error=type(primary_error).__name__,
            fallback_error=type(fallback_error).__name__,
        ) from fallback_error

    async def close(self) -> None:
        self.stop()
        try:
            await self._backend.close()
        finally:
            fallback = self._media_fallback
            close = getattr(fallback, "close", None)
            if callable(close):
                try:
                    await close()
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    log.warning(
                        "Muse cookie media fallback close failed (%s)",
                        type(exc).__name__,
                    )
            self._set_disconnected("stopped")

    @property
    def backend_name(self) -> str:
        return str(getattr(self._backend, "name", "unknown"))

    def health(self) -> Mapping[str, Any]:
        details = dict(self._backend.health())
        details.setdefault("muse_backend", self.backend_name)
        details.setdefault("muse_backend_degraded", False)
        details.setdefault("muse_auth_state", "unknown")
        fallback = self._media_fallback
        if fallback is not None:
            details["muse_media_fallback"] = str(
                getattr(fallback, "name", "web")
            )
            fallback_health_getter = getattr(fallback, "health", None)
            fallback_health: Mapping[str, Any] = {}
            if callable(fallback_health_getter):
                try:
                    value = fallback_health_getter()
                    if isinstance(value, Mapping):
                        fallback_health = value
                except Exception:
                    fallback_health = {}
            details["muse_media_fallback_degraded"] = bool(
                fallback_health.get("muse_backend_degraded", False)
            )
            details["muse_media_fallback_auth_state"] = str(
                fallback_health.get("muse_auth_state", "unknown")
            )
            if "muse_media_fallback_session" in fallback_health:
                details["muse_media_fallback_session"] = bool(
                    fallback_health["muse_media_fallback_session"]
                )
            for source_key, target_key in (
                ("muse_web_last_keepalive_at", "muse_media_fallback_last_keepalive_at"),
                ("muse_web_retry_delay_s", "muse_media_fallback_retry_delay_s"),
            ):
                if source_key in fallback_health:
                    details[target_key] = fallback_health[source_key]
        return details

