"""Muse web-session backend: Netscape cookies, VM discovery, and keepalive."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import re
import tempfile
import time
import uuid
from dataclasses import dataclass
from datetime import timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any, Awaitable, Callable, Dict, List, Mapping, Optional, Sequence, Tuple
from urllib.parse import urlencode, urlsplit

import httpx
from musegadget.link_client import LinkSession
from musegadget.noise import Header
from websockets.asyncio.client import connect as websocket_connect
from websockets.exceptions import InvalidProxyStatus, InvalidStatus

from .muse_client import (
    HANDSHAKE_TIMEOUT_S,
    MUSE_NOISE_PATH,
    MuseAuthError,
    MuseBackend,
    MuseHttpError,
    MuseProtocolError,
    MuseTunnelMedia,
    MuseTunnelMediaError,
    MuseTransportFailure,
    MuseWakeResult,
    MuseUnavailable,
    MuseVM,
    TUNNEL_MEDIA_TIMEOUT_S,
    WAKE_TIMEOUT_S,
    download_tunnel_media_from_session,
    redacted_identifier,
    retry_after_seconds,
    safe_vm_state,
)
from .storage import ensure_private_dir

log = logging.getLogger(__name__)

WEB_API_BASE = "https://muse.ai"
WEB_NOISE_HOST = "hatch.metaaivm.com"
WEB_NOISE_PATH = "/v1/noise"
WEB_APP_ID = "hatch-web"
WEB_APP_VERSION = "2"
WEB_KEEPALIVE_S = 600.0
WEB_KEEPALIVE_BACKOFF_S = 30.0
WEB_KEEPALIVE_BACKOFF_MAX_S = 600.0
WEB_TOKEN_TTL_S = 20 * 60.0
WEB_HTTP_TIMEOUT_S = 20.0
WEB_WS_PING_INTERVAL_S = 20.0
WEB_WS_MAX_BYTES = 128 * 1024
WEB_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
WEB_ACCEPT = "application/json, text/plain, */*"
WEB_ACCEPT_LANGUAGE = "zh-CN,zh;q=0.9,en;q=0.8"
NETSCAPE_HTTPONLY_PREFIX = "#HttpOnly_"
COOKIE_NAME_RE = re.compile(r"[!#$%&'*+\-.^_`|~0-9A-Za-z]+")
COOKIE_HOST_RE = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)*")
HOST_COOKIE_PREFIX = "__Host-"
SECURE_COOKIE_PREFIX = "__Secure-"
CookieKey = Tuple[str, bool, str, str]


class MuseWebCookieError(MuseAuthError):
    def __init__(
        self,
        message: str,
        *,
        endpoint: Optional[str] = None,
        status: Optional[int] = None,
        reason: Optional[str] = None,
    ) -> None:
        super().__init__(message)
        self.endpoint = endpoint
        self.status = status
        self.reason = reason


@dataclass(frozen=True)
class NetscapeCookie:
    domain: str
    include_subdomains: bool
    path: str
    secure: bool
    expires: int
    name: str
    value: str
    http_only: bool = False

    @property
    def key(self) -> CookieKey:
        return (
            self.domain.lower(),
            self.include_subdomains,
            self.path,
            self.name,
        )

    def expired(self, now: float) -> bool:
        return self.expires > 0 and self.expires <= int(now)


def _allowed_cookie_domain(domain: str) -> bool:
    normalized = domain.strip().lower().lstrip(".")
    if not normalized or not COOKIE_HOST_RE.fullmatch(normalized):
        return False
    return (
        normalized == "muse.ai"
        or normalized.endswith(".muse.ai")
        or normalized == WEB_NOISE_HOST
        or normalized.endswith("." + WEB_NOISE_HOST)
    )


def _valid_cookie_name(name: str) -> bool:
    return bool(name and len(name) <= 256 and COOKIE_NAME_RE.fullmatch(name))


def _cookie_name_for_log(name: str) -> str:
    if not _valid_cookie_name(name):
        return "<invalid>"
    if len(name) <= 96:
        return name
    return name[:93] + "..."


def _valid_cookie_value(value: str) -> bool:
    return not any(
        ord(character) < 0x20 or ord(character) == 0x7F or character == ";"
        for character in value
    )


def _domain_matches(cookie: NetscapeCookie, host: str) -> bool:
    target = host.strip().lower().rstrip(".")
    domain = cookie.domain.strip().lower().lstrip(".")
    if target == domain:
        return True
    if not cookie.include_subdomains:
        return False
    return target.endswith("." + domain)


def _path_matches(cookie_path: str, request_path: str) -> bool:
    if cookie_path == "/":
        return request_path.startswith("/")
    base = cookie_path.rstrip("/")
    return request_path == base or request_path.startswith(base + "/")


def parse_netscape_cookies(text: str, now: float) -> List[NetscapeCookie]:
    parsed: Dict[CookieKey, NetscapeCookie] = {}
    for raw_line in text.split("\n"):
        line = raw_line[:-1] if raw_line.endswith("\r") else raw_line
        if not line.strip():
            continue
        http_only = line.startswith(NETSCAPE_HTTPONLY_PREFIX)
        if http_only:
            line = line[len(NETSCAPE_HTTPONLY_PREFIX) :]
        elif line.startswith("#"):
            continue
        fields = line.split("\t")
        if len(fields) != 7:
            continue
        raw_domain, include_raw, path, secure_raw, expires_raw, name, value = fields
        domain = raw_domain.strip().lower().lstrip(".")
        if not _allowed_cookie_domain(domain):
            continue
        if not _valid_cookie_name(name) or not _valid_cookie_value(value):
            continue
        if not path.startswith("/") or any(ord(character) < 0x20 for character in path):
            continue
        try:
            expires = max(0, int(float(expires_raw)))
        except (TypeError, ValueError, OverflowError):
            continue
        include_subdomains = (
            include_raw.strip().upper() == "TRUE"
            or raw_domain.strip().startswith(".")
        )
        secure = secure_raw.strip().upper() == "TRUE"
        if name.startswith(HOST_COOKIE_PREFIX):
            if path != "/" or not secure:
                log.warning(
                    "Muse web __Host- cookie export ignored "
                    "(name=%s, reason=invalid_prefix_attributes)",
                    _cookie_name_for_log(name),
                )
                continue
            if include_subdomains or raw_domain.strip().startswith("."):
                log.warning(
                    "Muse web __Host- cookie export normalized to "
                    "host-" "only scope "
                    "(name=%s, host=%s)",
                    _cookie_name_for_log(name),
                    domain,
                )
            include_subdomains = False
        cookie = NetscapeCookie(
            domain=domain,
            include_subdomains=include_subdomains,
            path=path,
            secure=secure,
            expires=expires,
            name=name,
            value=value,
            http_only=http_only,
        )
        if cookie.expired(now):
            continue
        parsed[cookie.key] = cookie
    return list(parsed.values())


def load_netscape_cookies(path: Path, now: float) -> List[NetscapeCookie]:
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError as exc:
        raise MuseWebCookieError(
            "Muse web cookie file is missing; export fresh cookies from muse.ai"
        ) from exc
    except (OSError, UnicodeError) as exc:
        raise MuseWebCookieError(
            "Muse web cookie file could not be read"
        ) from exc
    return parse_netscape_cookies(text, now)


def cookies_for_request(
    cookies: Sequence[NetscapeCookie],
    *,
    host: str,
    path: str,
    now: float,
) -> str:
    candidates = [
        cookie
        for cookie in cookies
        if not cookie.expired(now)
        and _domain_matches(cookie, host)
        and _path_matches(cookie.path, path)
    ]
    target = host.strip().lower().rstrip(".")
    by_name: Dict[str, NetscapeCookie] = {}
    for cookie in candidates:
        current = by_name.get(cookie.name)
        if current is None or _cookie_priority(cookie, target) < _cookie_priority(
            current, target
        ):
            by_name[cookie.name] = cookie
    selected = list(by_name.values())
    selected.sort(key=lambda cookie: _cookie_priority(cookie, target))
    return "; ".join(f"{cookie.name}={cookie.value}" for cookie in selected)


def _cookie_priority(
    cookie: NetscapeCookie,
    request_host: str,
) -> Tuple[int, int, int]:
    domain = cookie.domain.lower().lstrip(".")
    if domain == request_host:
        match_kind = 0 if not cookie.include_subdomains else 1
    else:
        match_kind = 2
    return (-len(cookie.path), match_kind, -len(domain))


@dataclass(frozen=True)
class CookieMergeResult:
    cookies: Tuple[NetscapeCookie, ...]
    updated_keys: Tuple[CookieKey, ...]
    removed_keys: Tuple[CookieKey, ...]
    ignored_removals: Tuple[CookieKey, ...]
    rejected: Tuple[Tuple[str, str], ...]
    removal_headers: int


def _cookie_names(keys: Sequence[CookieKey]) -> str:
    names: List[str] = []
    for key in keys:
        name = _cookie_name_for_log(key[3])
        if name not in names:
            names.append(name)
    return ",".join(names) if names else "-"


def _parse_set_cookie(
    header: str,
    *,
    request_host: str,
    request_path: str,
    now: float,
) -> Tuple[
    Optional[NetscapeCookie],
    Optional[CookieKey],
    Optional[Tuple[str, str]],
]:
    parts = header.split(";")
    if not parts or "=" not in parts[0]:
        return None, None, ("<invalid>", "missing_name")
    name, value = (item.strip() for item in parts[0].split("=", 1))
    safe_name = _cookie_name_for_log(name)
    if len(value) >= 2 and value[0] == value[-1] == '"':
        value = value[1:-1]
    if not _valid_cookie_name(name) or not _valid_cookie_value(value):
        return None, None, (safe_name, "invalid_name_or_value")
    domain: Optional[str] = None
    domain_attribute = False
    path = "/"
    path_attribute = False
    max_age: Optional[int] = None
    expires_at: Optional[int] = None
    http_only = False
    secure = False
    for attribute in parts[1:]:
        key, separator, raw_value = attribute.partition("=")
        key = key.strip().lower()
        raw_value = raw_value.strip()
        if key == "domain" and separator:
            domain_attribute = True
            candidate = raw_value.lower().lstrip(".")
            if (
                not _allowed_cookie_domain(candidate)
                or not (
                    request_host == candidate
                    or request_host.endswith("." + candidate)
                )
            ):
                return None, None, (safe_name, "domain_not_allowed")
            domain = candidate
        elif key == "path" and separator:
            if raw_value.startswith("/"):
                path_attribute = True
                path = raw_value
            else:
                return None, None, (safe_name, "path_invalid")
        elif key == "max-age" and separator:
            try:
                max_age = int(raw_value)
            except ValueError:
                continue
        elif key == "expires" and separator:
            try:
                parsed = parsedate_to_datetime(raw_value)
                if parsed.tzinfo is None:
                    parsed = parsed.replace(tzinfo=timezone.utc)
                expires_at = int(parsed.timestamp())
            except (TypeError, ValueError, OverflowError):
                continue
        elif key == "httponly":
            http_only = True
        elif key == "secure":
            secure = True
    if name.startswith(HOST_COOKIE_PREFIX):
        if domain_attribute:
            return None, None, (safe_name, "host_prefix_domain")
        if not secure:
            return None, None, (safe_name, "host_prefix_insecure")
        if not path_attribute or path != "/":
            return None, None, (safe_name, "host_prefix_path")
    if name.startswith(SECURE_COOKIE_PREFIX) and not secure:
        return None, None, (safe_name, "secure_prefix_insecure")
    cookie_domain = domain or request_host.lower().rstrip(".")
    if not _allowed_cookie_domain(cookie_domain):
        return None, None, (safe_name, "domain_not_allowed")
    expired = max_age is not None and max_age <= 0
    expiry = 0
    if max_age is not None and max_age > 0:
        expiry = int(now + max_age)
    elif expires_at is not None:
        if expires_at <= int(now):
            expired = True
        else:
            expiry = expires_at
    include_subdomains = domain_attribute
    key = (cookie_domain, include_subdomains, path, name)
    if expired:
        return None, key, None
    return (
        NetscapeCookie(
            domain=cookie_domain,
            include_subdomains=include_subdomains,
            path=path,
            secure=secure,
            expires=expiry,
            name=name,
            value=value,
            http_only=http_only,
        ),
        None,
        None,
    )


def merge_response_cookies(
    cookies: Sequence[NetscapeCookie],
    set_cookie_headers: Sequence[str],
    *,
    request_host: str,
    now: float,
    request_path: str = "/",
) -> CookieMergeResult:
    keyed = {cookie.key: cookie for cookie in cookies if not cookie.expired(now)}
    initial = dict(keyed)
    ignored_removals: List[CookieKey] = []
    rejected: List[Tuple[str, str]] = []
    removal_headers = 0
    for header in set_cookie_headers:
        cookie, removal, rejection = _parse_set_cookie(
            header,
            request_host=request_host,
            request_path=request_path,
            now=now,
        )
        if rejection is not None:
            rejected.append(rejection)
        if removal is not None:
            removal_headers += 1
            if removal not in keyed:
                ignored_removals.append(removal)
            keyed.pop(removal, None)
        elif cookie is not None:
            keyed[cookie.key] = cookie
    updated_keys = tuple(
        key for key, cookie in keyed.items() if initial.get(key) != cookie
    )
    removed_keys = tuple(key for key in initial if key not in keyed)
    return CookieMergeResult(
        cookies=tuple(keyed.values()),
        updated_keys=updated_keys,
        removed_keys=removed_keys,
        ignored_removals=tuple(ignored_removals),
        rejected=tuple(rejected),
        removal_headers=removal_headers,
    )


def write_netscape_cookies(path: Path, cookies: Sequence[NetscapeCookie]) -> None:
    ensure_private_dir(path.parent)
    lines: List[str] = []
    for cookie in cookies:
        if not _allowed_cookie_domain(cookie.domain):
            continue
        if not _valid_cookie_name(cookie.name) or not _valid_cookie_value(cookie.value):
            continue
        domain = cookie.domain.lstrip(".")
        include_subdomains = cookie.include_subdomains
        cookie_path = cookie.path
        secure = cookie.secure
        if cookie.name.startswith(HOST_COOKIE_PREFIX):
            include_subdomains = False
            cookie_path = "/"
            secure = True
        field_domain = "." + domain if include_subdomains else domain
        if cookie.http_only:
            field_domain = NETSCAPE_HTTPONLY_PREFIX + field_domain
        lines.append(
            "\t".join(
                (
                    field_domain,
                    "TRUE" if include_subdomains else "FALSE",
                    cookie_path,
                    "TRUE" if secure else "FALSE",
                    str(cookie.expires),
                    cookie.name,
                    cookie.value,
                )
            )
        )
    payload = ("\n".join(lines) + ("\n" if lines else "")).encode("utf-8")
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=".cookies-",
        suffix=".tmp",
        dir=str(path.parent),
    )
    temporary = Path(temporary_name)
    try:
        os.fchmod(descriptor, 0o600)
        with os.fdopen(descriptor, "wb") as output:
            descriptor = -1
            output.write(payload)
            output.flush()
            os.fsync(output.fileno())
        os.replace(temporary, path)
        os.chmod(path, 0o600)
        with contextlib.suppress(OSError):
            directory = os.open(path.parent, os.O_RDONLY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
    except BaseException:
        if descriptor >= 0:
            with contextlib.suppress(OSError):
                os.close(descriptor)
        with contextlib.suppress(OSError):
            temporary.unlink()
        raise


def build_web_noise_url(
    *,
    vm_id: str,
    auth_token: str,
    notary_token: str,
    request_id: Optional[str] = None,
) -> str:
    query = [
        ("vm_id", vm_id),
        ("auth_token", auth_token),
        ("notary_token", notary_token),
    ]
    query.extend(
        [
            ("app_id", WEB_APP_ID),
            ("app_version", WEB_APP_VERSION),
            ("request_id", request_id or str(uuid.uuid4())),
        ]
    )
    return f"wss://{WEB_NOISE_HOST}{WEB_NOISE_PATH}?{urlencode(query)}"


class WebNoiseSession(LinkSession):
    def __init__(
        self,
        *,
        vm_id: str,
        auth_token: str,
        notary_token: str,
    ) -> None:
        super().__init__(
            noise_host=WEB_NOISE_HOST,
            vm_id=vm_id,
            vm_auth_token=auth_token,
            device=None,
            run_command=lambda command, params, timeout_ms: {
                "ok": False,
                "error": "device commands are disabled in wechat-muse-bridge",
            },
            app_id=WEB_APP_ID,
            register_device=False,
        )
        self._web_auth_token = auth_token
        self._web_notary_token = notary_token
        self._web_vm_id = vm_id

    @staticmethod
    def _http_headers(headers: Sequence[Header] = ()) -> List[Header]:
        result = [
            *headers,
            Header("x-request-id", str(uuid.uuid4())),
            Header("x-app-id", WEB_APP_ID),
        ]
        if not any(header.key.lower() == "accept-encoding" for header in headers):
            result.insert(0, Header("Accept-Encoding", "identity"))
        if not any(header.key.lower() == "accept-language" for header in headers):
            result.append(Header("Accept-Language", WEB_ACCEPT_LANGUAGE))
        return result

    async def _open(self):
        if not self.owned():
            raise ConnectionError("Muse web session is no longer owned")
        target = build_web_noise_url(
            vm_id=self._web_vm_id,
            auth_token=self._web_auth_token,
            notary_token=self._web_notary_token,
        )
        try:
            return await websocket_connect(
                target,
                user_agent_header=WEB_USER_AGENT,
                compression=None,
                open_timeout=HANDSHAKE_TIMEOUT_S,
                ping_interval=WEB_WS_PING_INTERVAL_S,
                ping_timeout=WEB_WS_PING_INTERVAL_S,
                max_size=WEB_WS_MAX_BYTES,
            )
        except asyncio.CancelledError:
            raise
        except InvalidStatus as exc:
            status = exc.response.status_code
            raise MuseTransportFailure(
                "Muse web Noise upgrade rejected",
                backend="web",
                phase="websocket_upgrade",
                host=WEB_NOISE_HOST,
                path=MUSE_NOISE_PATH,
                status=status,
                outcome="unreachable" if status in {502, 503, 504} else "rejected",
                error="InvalidStatus",
                wake_eligible=status in {502, 503, 504},
            ) from None
        except InvalidProxyStatus as exc:
            raise MuseTransportFailure(
                "Muse web proxy rejected the WebSocket tunnel",
                backend="web",
                phase="proxy_connect",
                host=WEB_NOISE_HOST,
                path=MUSE_NOISE_PATH,
                status=exc.response.status_code,
                error="InvalidProxyStatus",
                wake_eligible=False,
            ) from None
        except Exception as exc:
            raise MuseTransportFailure(
                "Muse web Noise connection failed",
                backend="web",
                phase="websocket_connect",
                host=WEB_NOISE_HOST,
                path=MUSE_NOISE_PATH,
                error=type(exc).__name__,
                wake_eligible=False,
            ) from None


def _valid_vm_id(value: Any) -> Optional[str]:
    if not isinstance(value, str) or not 1 <= len(value) <= 128:
        return None
    if all(
        character.isascii()
        and (character.isalnum() or character in {"_", "-"})
        for character in value
    ):
        return value
    return None


def parse_web_vms(data: Mapping[str, Any]) -> List[MuseVM]:
    entries: List[Mapping[str, Any]] = []
    for collection in ("vms", "vm_list"):
        raw_items = data.get(collection)
        if isinstance(raw_items, list):
            entries.extend(item for item in raw_items if isinstance(item, dict))
    top_vm = _valid_vm_id(data.get("vm_id"))
    top_state = safe_vm_state(data.get("vm_state"))
    if top_vm and all(
        _valid_vm_id(item.get("vm_id") or item.get("id")) != top_vm
        for item in entries
    ):
        entries.insert(0, {"vm_id": top_vm, "vm_state": top_state})
    result: List[MuseVM] = []
    seen = set()
    for index, item in enumerate(entries):
        vm_id = _valid_vm_id(item.get("vm_id") or item.get("id"))
        if not vm_id or vm_id in seen:
            continue
        seen.add(vm_id)
        raw_name = item.get("vm_name") or item.get("name")
        name = raw_name.strip() if isinstance(raw_name, str) else ""
        state = safe_vm_state(item.get("vm_state"))
        if not state and vm_id == top_vm:
            state = top_state
        result.append(
            MuseVM(
                vm_id=vm_id,
                name=name,
                ws_url=f"wss://{WEB_NOISE_HOST}{WEB_NOISE_PATH}",
                auth_token="",
                is_default=(
                    vm_id == top_vm
                    or item.get("default") is True
                    or item.get("is_default") is True
                    or (index == 0 and len(entries) == 1)
                ),
                state=state,
            )
        )
    return result


class WebMuseBackend(MuseBackend):
    name = "web"
    app_id = WEB_APP_ID
    supports_wake = True
    device_id = None
    preferred_vm_id = None

    def __init__(
        self,
        *,
        cookie_file: Path,
        keepalive_s: float = WEB_KEEPALIVE_S,
        client: Optional[httpx.AsyncClient] = None,
        clock: Callable[[], float] = time.time,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        api_base_url: str = WEB_API_BASE,
        purpose: str = "chat",
    ) -> None:
        if keepalive_s < 0:
            raise ValueError("Muse web keepalive interval must not be negative")
        parsed = urlsplit(api_base_url)
        if (
            parsed.scheme != "https"
            or (parsed.hostname or "").lower() != "muse.ai"
            or parsed.query
            or parsed.fragment
            or parsed.username is not None
        ):
            raise ValueError("Muse web API URL must be https://muse.ai")
        self.cookie_file = cookie_file
        self.keepalive_s = float(keepalive_s)
        normalized_purpose = purpose.strip().lower() if isinstance(purpose, str) else ""
        self.purpose = (
            normalized_purpose
            if 0 < len(normalized_purpose) <= 16
            and all(
                character.isascii()
                and (character.isalnum() or character in {"_", "-"})
                for character in normalized_purpose
            )
            else "chat"
        )
        self._api_base_url = api_base_url.rstrip("/")
        self._client = client or httpx.AsyncClient(
            timeout=httpx.Timeout(WEB_HTTP_TIMEOUT_S),
            follow_redirects=False,
        )
        self._owns_client = client is None
        self._clock = clock
        self._sleep = sleep
        self._cookies: List[NetscapeCookie] = []
        self._cookie_mtime_ns: Optional[int] = None
        self._cookies_loaded = False
        self._permission_warning_logged = False
        self._tokens: Dict[str, Tuple[str, str, float]] = {}
        self._degraded = False
        self._auth_state = "not_loaded"
        self._last_error: Optional[str] = None
        self._last_keepalive_at: Optional[float] = None
        self._retry_delay_s: Optional[float] = None
        self._keepalive_failures = 0
        self._keepalive_task: Optional[asyncio.Task] = None
        self._request_lock = asyncio.Lock()
        self._closed = False

    async def start(self) -> None:
        if self._closed:
            raise MuseUnavailable("Muse web backend is closed")
        if (
            self.keepalive_s > 0
            and self._keepalive_task is None
        ):
            self._keepalive_task = asyncio.create_task(
                self._keepalive_loop(),
                name="muse-web-keepalive",
            )

    async def close(self) -> None:
        self._closed = True
        task = self._keepalive_task
        self._keepalive_task = None
        if task is not None and not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        if self._owns_client:
            await self._client.aclose()

    def health(self) -> Mapping[str, Any]:
        return {
            "muse_backend": self.name,
            "muse_backend_degraded": self._degraded,
            "muse_auth_state": self._auth_state,
            "muse_web_last_keepalive_at": self._last_keepalive_at,
            "muse_web_retry_delay_s": self._retry_delay_s,
            "muse_web_purpose": self.purpose,
        }

    def _api_headers(self, cookie_header: str) -> Dict[str, str]:
        return {
            "Accept": WEB_ACCEPT,
            "Accept-Encoding": "gzip, deflate",
            "Accept-Language": WEB_ACCEPT_LANGUAGE,
            "Cookie": cookie_header,
            "Origin": self._api_base_url,
            "Referer": self._api_base_url + "/",
            "User-Agent": WEB_USER_AGENT,
            "sec-fetch-dest": "empty",
            "sec-fetch-mode": "cors",
            "sec-fetch-site": "same-origin",
        }

    def _mark_degraded(
        self,
        reason: str,
        *,
        expired: bool,
        endpoint: Optional[str] = None,
        status: Optional[int] = None,
    ) -> None:
        rejected = endpoint is not None and status in {401, 403}
        diagnostic = (
            f"{reason}:{endpoint}:{status}" if endpoint is not None else reason
        )
        previous = self._last_error
        self._degraded = True
        if rejected:
            self._auth_state = "rejected"
        else:
            self._auth_state = "expired" if expired else "degraded"
        self._last_error = diagnostic
        if previous == diagnostic:
            return
        if rejected:
            log.warning(
                "Muse web API rejected cookies (endpoint=%s, status=%d, "
                "reason=rejected); export fresh cookies from muse.ai, replace "
                "the configured cookie file with mode 0600, and wait for the "
                "next retry (channel=web, purpose=%s)",
                endpoint,
                status,
                self.purpose,
            )
        elif expired:
            log.warning(
                "Muse web cookies are expired or missing; export fresh cookies "
                "from muse.ai, replace the configured cookie file with mode 0600, "
                "and wait for the next retry (channel=web, purpose=%s)",
                self.purpose,
            )
        else:
            log.warning(
                "Muse web authentication failed (%s); retrying with backoff "
                "(channel=web, purpose=%s)",
                reason,
                self.purpose,
            )

    def _mark_healthy(self) -> None:
        was_degraded = self._degraded
        self._degraded = False
        self._auth_state = "ok"
        self._last_error = None
        self._retry_delay_s = None
        self._keepalive_failures = 0
        if was_degraded:
            log.info(
                "Muse web authentication recovered (channel=web, purpose=%s)",
                self.purpose,
            )

    def _warn_if_broad_permissions(self, mode: int) -> None:
        if mode & 0o077 and not self._permission_warning_logged:
            self._permission_warning_logged = True
            log.warning(
                "Muse web cookie file permissions are broader than 0600; "
                "run chmod 600 on the configured cookie file"
            )

    def _check_cookie_permissions(self, path: Path) -> None:
        try:
            mode = path.stat().st_mode
        except OSError:
            return
        self._warn_if_broad_permissions(mode)

    def _load_cookie_file(self) -> List[NetscapeCookie]:
        self._check_cookie_permissions(self.cookie_file)
        cookies = load_netscape_cookies(self.cookie_file, self._clock())
        try:
            self._cookie_mtime_ns = self.cookie_file.stat().st_mtime_ns
        except OSError:
            self._cookie_mtime_ns = None
        self._cookies = cookies
        self._cookies_loaded = True
        if not cookies:
            self._mark_degraded("web_cookie_expired", expired=True)
            raise MuseWebCookieError(
                "Muse web cookie file contains no usable muse.ai cookies"
            )
        return cookies

    def _ensure_cookies(self) -> List[NetscapeCookie]:
        try:
            mtime = self.cookie_file.stat().st_mtime_ns
        except FileNotFoundError as exc:
            self._mark_degraded("web_cookie_expired", expired=True)
            raise MuseWebCookieError(
                "Muse web cookie file is missing; export fresh cookies from muse.ai"
            ) from exc
        except OSError as exc:
            self._mark_degraded("web_cookie_unreadable", expired=False)
            raise MuseWebCookieError("Muse web cookie file could not be read") from exc
        if not self._cookies_loaded or mtime != self._cookie_mtime_ns:
            return self._load_cookie_file()
        active = [cookie for cookie in self._cookies if not cookie.expired(self._clock())]
        if not active:
            self._mark_degraded("web_cookie_expired", expired=True)
            raise MuseWebCookieError(
                "Muse web cookies are expired; export fresh cookies from muse.ai"
            )
        self._cookies = active
        return active

    def _apply_response_cookies(
        self,
        response: httpx.Response,
        *,
        request_host: str,
        request_path: str,
    ) -> None:
        headers = response.headers.get_list("set-cookie")
        if not headers:
            return
        try:
            mtime = self.cookie_file.stat().st_mtime_ns
        except OSError:
            mtime = None
        if mtime is not None and mtime != self._cookie_mtime_ns:
            self._load_cookie_file()
        result = merge_response_cookies(
            self._cookies,
            headers,
            request_host=request_host,
            request_path=request_path,
            now=self._clock(),
        )
        for name, reason in result.rejected:
            log.warning(
                "Muse web Set-Cookie ignored (name=%s, reason=%s)",
                name,
                reason,
            )
        updated = len(result.updated_keys)
        removed = len(result.removed_keys)
        if not updated and not removed:
            if result.ignored_removals:
                log.info(
                    "Muse web Set-Cookie removals ignored "
                    "(names=%s, reason=scope_not_present)",
                    _cookie_names(result.ignored_removals),
                )
            return
        write_netscape_cookies(self.cookie_file, result.cookies)
        self._cookies = list(result.cookies)
        try:
            self._cookie_mtime_ns = self.cookie_file.stat().st_mtime_ns
        except OSError:
            self._cookie_mtime_ns = None
        log.info(
            "Muse web cookies rotated (updated=%d, removed=%d); "
            "updated_names=%s removed_names=%s removal_headers=%d "
            "ignored_removal_names=%s rejected_headers=%d "
            "channel=web purpose=%s",
            updated,
            removed,
            _cookie_names(result.updated_keys),
            _cookie_names(result.removed_keys),
            result.removal_headers,
            _cookie_names(result.ignored_removals),
            len(result.rejected),
            self.purpose,
        )

    async def _request_json(
        self,
        method: str,
        path: str,
        payload: Optional[Mapping[str, Any]] = None,
    ) -> Dict[str, Any]:
        async with self._request_lock:
            return await self._request_json_once(method, path, payload)

    async def _request_json_once(
        self,
        method: str,
        path: str,
        payload: Optional[Mapping[str, Any]] = None,
    ) -> Dict[str, Any]:
        cookies = self._ensure_cookies()
        api_host = (urlsplit(self._api_base_url).hostname or "").lower()
        request_path = urlsplit(path).path or "/"
        cookie_header = cookies_for_request(
            cookies,
            host=api_host,
            path=request_path,
            now=self._clock(),
        )
        if not cookie_header:
            self._mark_degraded("web_cookie_expired", expired=True)
            raise MuseWebCookieError(
                "no Muse web cookies apply to muse.ai; export fresh cookies"
            )
        headers = self._api_headers(cookie_header)
        request_kwargs: Dict[str, Any] = {}
        if payload is not None:
            request_kwargs["json"] = dict(payload)
        try:
            response = await self._client.request(
                method,
                self._api_base_url + path,
                headers=headers,
                timeout=WEB_HTTP_TIMEOUT_S,
                **request_kwargs,
            )
        except asyncio.CancelledError:
            raise
        except (httpx.TimeoutException, httpx.TransportError) as exc:
            self._mark_degraded("web_api_network", expired=False)
            raise MuseUnavailable("Muse web API request failed") from exc
        if response.status_code in {401, 403}:
            status = response.status_code
            self._mark_degraded(
                f"web_http_rejected_{status}",
                expired=False,
                endpoint=request_path,
                status=status,
            )
            raise MuseWebCookieError(
                "Muse web API rejected cookies "
                f"(endpoint={request_path}, status={status})",
                endpoint=request_path,
                status=status,
                reason="rejected",
            )
        if response.status_code < 200 or response.status_code >= 300:
            raise MuseHttpError(response.status_code, path)
        try:
            self._apply_response_cookies(
                response,
                request_host=api_host,
                request_path=request_path,
            )
        except (MuseWebCookieError, httpx.HTTPError, OSError) as exc:
            self._mark_degraded("cookie_write_failed", expired=False)
            raise MuseWebCookieError(
                "rotated Muse web cookies could not be saved"
            ) from exc
        try:
            decoded = json.loads(response.content)
        except (ValueError, UnicodeError, RecursionError) as exc:
            raise MuseProtocolError("Muse web API returned invalid JSON") from exc
        if not isinstance(decoded, dict):
            raise MuseProtocolError("Muse web API returned a non-object response")
        self._mark_healthy()
        return decoded

    async def list_vms(self) -> Sequence[MuseVM]:
        data = await self._request_json("GET", "/api/session")
        vms = parse_web_vms(data)
        if not vms:
            raise MuseProtocolError("Muse web session returned no VM")
        return vms

    async def wake_vm(self, vm: MuseVM) -> Optional[MuseWakeResult]:
        request_path = "/api/hatch/vm/wake"
        api_host = (urlsplit(self._api_base_url).hostname or "").lower()
        async with self._request_lock:
            if self._closed:
                return None
            try:
                cookies = self._ensure_cookies()
            except Exception as exc:
                log.warning(
                    "Muse web VM wake skipped "
                    "(host=%s, path=%s, error=%s, channel=web, purpose=%s)",
                    api_host,
                    request_path,
                    type(exc).__name__,
                    self.purpose,
                )
                return None
            cookie_header = cookies_for_request(
                cookies,
                host=api_host,
                path=request_path,
                now=self._clock(),
            )
            if not cookie_header:
                return None
            try:
                response = await self._client.request(
                    "POST",
                    self._api_base_url + request_path,
                    headers=self._api_headers(cookie_header),
                    json={"vm_id": vm.vm_id},
                    timeout=WAKE_TIMEOUT_S,
                    follow_redirects=False,
                )
            except asyncio.CancelledError:
                raise
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                log.warning(
                    "Muse web VM wake request failed "
                    "(host=%s, path=%s, status=none, error=%s, "
                    "channel=web, purpose=%s)",
                    api_host,
                    request_path,
                    type(exc).__name__,
                    self.purpose,
                )
                return MuseWakeResult(status=None)
            if 200 <= response.status_code < 300:
                try:
                    self._apply_response_cookies(
                        response,
                        request_host=api_host,
                        request_path=request_path,
                    )
                except Exception as exc:
                    log.warning(
                        "Muse web VM wake could not save rotated cookies "
                        "(%s, channel=web, purpose=%s)",
                        type(exc).__name__,
                        self.purpose,
                    )
            return MuseWakeResult(
                status=response.status_code,
                retry_after_s=retry_after_seconds(
                    response.headers.get("Retry-After"),
                    now=self._clock(),
                ),
            )

    async def _token_for(self, vm_id: str) -> Tuple[str, str]:
        now = self._clock()
        cached = self._tokens.get(vm_id)
        if cached is not None and now < cached[2]:
            return cached[0], cached[1]
        response = await self._request_json(
            "POST",
            "/api/hatch/token",
            {
                "vmAddress": f"{vm_id}.metaaivm.com",
                "vmName": vm_id,
            },
        )
        token = response.get("token")
        notary = response.get("notary_token")
        if not isinstance(notary, str):
            notary = ""
        if not isinstance(token, str) or not token.strip():
            raise MuseProtocolError("Muse web token response omitted token")
        token = token.strip()
        if not token or len(token) > 8192 or any(
            ord(character) < 0x21 or ord(character) == 0x7F for character in token
        ):
            raise MuseProtocolError("Muse web token response was invalid")
        if not notary:
            fallback = await self._request_json(
                "POST",
                "/api/hatch/noise-notary-token",
                {"vmName": vm_id},
            )
            raw_notary = fallback.get("notaryToken") or fallback.get("notary_token")
            if isinstance(raw_notary, str):
                notary = raw_notary.strip()
        if len(notary) > 8192 or any(
            ord(character) < 0x21 or ord(character) == 0x7F for character in notary
        ):
            raise MuseProtocolError("Muse web notary token response was invalid")
        self._tokens[vm_id] = (token, notary, now + WEB_TOKEN_TTL_S)
        return token, notary

    async def create_session(self, vm: MuseVM) -> WebNoiseSession:
        token, notary = await self._token_for(vm.vm_id)
        return WebNoiseSession(
            vm_id=vm.vm_id,
            auth_token=token,
            notary_token=notary,
        )

    def reset_session_credentials(self) -> None:
        self._tokens.clear()

    async def keepalive_once(self) -> bool:
        try:
            await self._request_json("GET", "/api/session")
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._keepalive_failures += 1
            delay = min(
                WEB_KEEPALIVE_BACKOFF_S * (2 ** min(self._keepalive_failures - 1, 5)),
                WEB_KEEPALIVE_BACKOFF_MAX_S,
            )
            self._retry_delay_s = delay
            if not self._degraded:
                self._mark_degraded(
                    f"web_keepalive_{type(exc).__name__}",
                    expired=False,
                )
            return False
        self._last_keepalive_at = self._clock()
        self._retry_delay_s = None
        return True

    async def _keepalive_loop(self) -> None:
        delay = self.keepalive_s
        while not self._closed:
            await self._sleep(delay)
            if self._closed:
                break
            ok = await self.keepalive_once()
            if ok:
                delay = self.keepalive_s
            else:
                delay = self._retry_delay_s or WEB_KEEPALIVE_BACKOFF_S


class WebMediaFallback:
    """Keep a secondary hatch-web Noise session for gadget media fallbacks."""

    name = "web"

    def __init__(self, backend: WebMuseBackend) -> None:
        self._backend = backend
        self._started = False
        self._closed = False
        self._session_lock = asyncio.Lock()
        self._session: Optional[WebNoiseSession] = None
        self._session_task: Optional[asyncio.Task] = None
        self._local_stop: Optional[asyncio.Event] = None
        self._vm_id: Optional[str] = None

    async def start(self) -> None:
        if self._closed:
            raise MuseUnavailable("Muse web media fallback is closed")
        if self._started:
            return
        await self._backend.start()
        self._started = True

    async def _drop_session_locked(self) -> None:
        task = self._session_task
        stop = self._local_stop
        self._session = None
        self._session_task = None
        self._local_stop = None
        self._vm_id = None
        if stop is not None:
            stop.set()
        if task is not None:
            if not task.done():
                task.cancel()
            with contextlib.suppress(BaseException):
                await asyncio.gather(task, return_exceptions=True)

    async def close(self) -> None:
        self._closed = True
        async with self._session_lock:
            await self._drop_session_locked()
        await self._backend.close()

    async def _session_for_vm(self, vm_id: str) -> WebNoiseSession:
        async with self._session_lock:
            if self._closed:
                raise MuseUnavailable("Muse web media fallback is closed")
            await self.start()
            if (
                self._session is not None
                and self._session_task is not None
                and not self._session_task.done()
                and self._vm_id == vm_id
            ):
                return self._session

            await self._drop_session_locked()
            vms = await self._backend.list_vms()
            selected = next((vm for vm in vms if vm.vm_id == vm_id), None)
            if selected is None:
                log.warning(
                    "Muse media tunnel selected VM unavailable "
                    "(channel=web, purpose=media, candidates=%d, id_prefix=%s)",
                    len(vms),
                    redacted_identifier(vm_id, 8),
                )
                raise MuseTunnelMediaError(
                    "Muse web fallback does not include the current VM"
                )
            log.info(
                "Muse web selected VM "
                "(candidates=%d, id_prefix=%s, state=%s, "
                "channel=web, purpose=media)",
                len(vms),
                redacted_identifier(selected.vm_id, 8),
                selected.state or "unknown",
            )

            session = await self._backend.create_session(selected)
            local_stop = asyncio.Event()
            task = asyncio.create_task(
                session.run(local_stop),
                name="muse-web-media-fallback",
            )
            try:
                await session.wait_transport_ready(HANDSHAKE_TIMEOUT_S)
                if task.done():
                    await asyncio.gather(task, return_exceptions=True)
                    raise MuseTunnelMediaError(
                        "Muse web fallback session ended before use"
                    )
            except asyncio.CancelledError:
                local_stop.set()
                task.cancel()
                with contextlib.suppress(BaseException):
                    await asyncio.gather(task, return_exceptions=True)
                raise
            except Exception as exc:
                failure: BaseException = exc
                session_error: Optional[BaseException] = None
                if task.done() and not task.cancelled():
                    with contextlib.suppress(BaseException):
                        session_error = task.exception()
                if isinstance(session_error, MuseTransportFailure):
                    failure = session_error
                if isinstance(failure, MuseTransportFailure):
                    log.warning(
                        "Muse media tunnel session failed "
                        "(channel=%s, purpose=media, phase=%s, host=%s, "
                        "path=%s, status=%s, outcome=%s, error=%s)",
                        failure.backend,
                        failure.phase,
                        failure.host,
                        failure.path,
                        failure.status if failure.status is not None else "unknown",
                        failure.outcome or "none",
                        failure.error or type(failure).__name__,
                    )
                else:
                    log.warning(
                        "Muse media tunnel session failed "
                        "(channel=web, purpose=media, phase=transport_ready, "
                        "host=%s, path=%s, status=unknown, outcome=none, error=%s)",
                        WEB_NOISE_HOST,
                        MUSE_NOISE_PATH,
                        type(failure).__name__,
                    )
                local_stop.set()
                task.cancel()
                with contextlib.suppress(BaseException):
                    await asyncio.gather(task, return_exceptions=True)
                raise failure

            self._session = session
            self._session_task = task
            self._local_stop = local_stop
            self._vm_id = vm_id
            return session

    async def download_tunnel_media(
        self,
        url: str,
        *,
        vm_id: Optional[str],
        destination_dir: Path,
        max_bytes: int,
        timeout_s: float = TUNNEL_MEDIA_TIMEOUT_S,
    ) -> MuseTunnelMedia:
        if not isinstance(vm_id, str) or not vm_id:
            raise MuseTunnelMediaError("Muse web fallback has no VM to bind")
        session = await self._session_for_vm(vm_id)
        try:
            return await download_tunnel_media_from_session(
                session,
                url=url,
                vm_id=vm_id,
                destination_dir=destination_dir,
                max_bytes=max_bytes,
                timeout_s=timeout_s,
                via="web",
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            async with self._session_lock:
                if self._session is session and (
                    self._session_task is None or self._session_task.done()
                ):
                    await self._drop_session_locked()
            raise

    def health(self) -> Mapping[str, Any]:
        health = dict(self._backend.health())
        health["muse_media_fallback_session"] = bool(
            self._session is not None
            and self._session_task is not None
            and not self._session_task.done()
        )
        return health
