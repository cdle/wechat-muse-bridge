"""Process configuration loaded exclusively from environment variables."""

from __future__ import annotations

import ipaddress
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Mapping, Optional
from urllib.parse import urlsplit

from .device_tools import (
    DEFAULT_TIMEOUT_MS as DEFAULT_DEVICE_TOOL_TIMEOUT_MS,
    MAX_OUTPUT_BYTES as MAX_DEVICE_TOOL_OUTPUT_BYTES,
    MAX_TIMEOUT_MS as MAX_DEVICE_TOOL_TIMEOUT_MS,
)

DEFAULT_WECHAT_API = "https://ilinkai.weixin.qq.com"
DEFAULT_WECHAT_CDN = "https://novac2c.cdn.weixin.qq.com/c2c"


def _env_int(env: Mapping[str, str], name: str, default: int) -> int:
    raw = env.get(name, "").strip()
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer") from exc


def _env_float(env: Mapping[str, str], name: str, default: float) -> float:
    raw = env.get(name, "").strip()
    if not raw:
        return default
    try:
        return float(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be a number") from exc


def _env_bool(env: Mapping[str, str], name: str, default: bool = False) -> bool:
    raw = env.get(name, "").strip().lower()
    if not raw:
        return default
    if raw in {"1", "true", "yes", "on"}:
        return True
    if raw in {"0", "false", "no", "off"}:
        return False
    raise ValueError(f"{name} must be a boolean (0/1, true/false)")


def _csv_set(raw: str) -> frozenset[str]:
    return frozenset(part.strip() for part in raw.split(",") if part.strip())


def _path_list(raw: str) -> tuple[Path, ...]:
    values: list[Path] = []
    for chunk in raw.split(os.pathsep):
        chunk = chunk.strip()
        if chunk:
            values.append(Path(chunk).expanduser().resolve(strict=False))
    return tuple(values)


def _require_https_url(name: str, value: str) -> str:
    parts = urlsplit(value)
    if parts.scheme != "https" or not parts.hostname:
        raise ValueError(f"{name} must be an https URL")
    if parts.username or "@" in parts.netloc or parts.query or parts.fragment:
        raise ValueError(f"{name} must not contain credentials, query, or fragment")
    return value.rstrip("/")


def _validate_loopback(host: str) -> str:
    normalized = host.strip().lower()
    if normalized == "localhost":
        return "127.0.0.1"
    try:
        address = ipaddress.ip_address(normalized)
    except ValueError as exc:
        raise ValueError("PUSH_HOST must be a loopback IP or localhost") from exc
    if not address.is_loopback:
        raise ValueError("PUSH_HOST must bind to loopback only")
    return str(address)


@dataclass(frozen=True)
class Settings:
    state_dir: Path
    muse_credentials_dir: Path
    muse_session_id: str
    muse_vm_id: Optional[str]
    wechat_owner_ids: frozenset[str]
    wechat_api_base_url: str
    wechat_cdn_base_url: str
    push_host: str
    push_port: int
    log_level: str
    debug: bool
    typing_interval_s: float
    typing_idle_timeout_s: float
    max_inbound_file_bytes: int
    max_download_bytes: int
    max_outbound_file_bytes: int
    max_extracted_text_chars: int
    stt_enabled: bool
    stt_model_path: Optional[Path]
    stt_language: Optional[str]
    file_allowed_dirs: tuple[Path, ...]
    reconnect_base_s: float = 2.0
    reconnect_max_s: float = 60.0
    healthy_session_s: float = 30.0
    stream_flush_delay_s: float = 0.5
    stream_first_flush_chars: int = 80
    stream_flush_chars: int = 240
    stream_min_flush_chars: int = 12
    stream_early_send_enabled: bool = False
    muse_backend: str = "gadget"
    muse_web_cookie_file: Path = Path("/data/cookies-muse.txt")
    muse_web_keepalive_s: float = 600.0
    dual_chat_fallback: bool = True
    device_tools_enabled: bool = False
    device_tools_workdir: Optional[Path] = None
    device_tools_timeout_ms: int = DEFAULT_DEVICE_TOOL_TIMEOUT_MS
    device_tools_output_bytes: int = MAX_DEVICE_TOOL_OUTPUT_BYTES

    @property
    def wechat_dir(self) -> Path:
        return self.state_dir / "wechat"

    @property
    def files_dir(self) -> Path:
        return self.state_dir / "files"

    @property
    def queue_dir(self) -> Path:
        return self.state_dir / "queue"

    @property
    def logs_dir(self) -> Path:
        return self.state_dir / "logs"

    @property
    def media_dir(self) -> Path:
        return self.state_dir / "media"

    @property
    def device_workspace_dir(self) -> Path:
        if self.device_tools_workdir is not None:
            return self.device_tools_workdir
        return self.state_dir / "workspace"

    @property
    def uses_muse_gadget(self) -> bool:
        return self.muse_backend in {"gadget", "dual"}

    @property
    def uses_muse_web(self) -> bool:
        return self.muse_backend in {"web", "dual"}

    def ensure_directories(self) -> None:
        for path in (
            self.state_dir,
            self.wechat_dir,
            self.files_dir,
            self.queue_dir,
            self.logs_dir,
            self.media_dir,
            self.media_dir / "inbound",
            self.media_dir / "outbound",
            self.state_dir / "tmp",
        ):
            path.mkdir(parents=True, exist_ok=True, mode=0o700)
            os.chmod(path, 0o700)

    @classmethod
    def from_env(cls, env: Optional[Mapping[str, str]] = None) -> "Settings":
        values = os.environ if env is None else env
        state_dir = Path(values.get("BRIDGE_STATE_DIR", "./data")).expanduser().resolve(strict=False)
        credentials = Path(
            values.get("MUSE_CREDENTIALS_DIR", str(state_dir / "muse"))
        ).expanduser().resolve(strict=False)
        session_id = values.get("MUSE_SESSION_ID", "").strip()
        if not session_id:
            raise ValueError("MUSE_SESSION_ID is required")
        api_url = _require_https_url(
            "WECHAT_API_BASE_URL",
            values.get("WECHAT_API_BASE_URL", DEFAULT_WECHAT_API).strip(),
        )
        cdn_url = _require_https_url(
            "WECHAT_CDN_BASE_URL",
            values.get("WECHAT_CDN_BASE_URL", DEFAULT_WECHAT_CDN).strip(),
        )
        push_host = _validate_loopback(values.get("PUSH_HOST", "127.0.0.1"))
        push_port = _env_int(values, "PUSH_PORT", 8765)
        if not 0 <= push_port <= 65535:
            raise ValueError("PUSH_PORT must be between 0 and 65535")
        log_level = values.get("LOG_LEVEL", "INFO").strip().upper() or "INFO"
        if log_level not in {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}:
            raise ValueError("LOG_LEVEL is invalid")
        stt_path_raw = values.get("STT_MODEL_PATH", "").strip()
        stt_path = (
            Path(stt_path_raw).expanduser().resolve(strict=False) if stt_path_raw else None
        )
        max_inbound = _env_int(values, "MAX_INBOUND_FILE_BYTES", 50 * 1024 * 1024)
        max_download = _env_int(values, "MAX_DOWNLOAD_BYTES", 100 * 1024 * 1024)
        max_outbound = _env_int(values, "MAX_OUTBOUND_FILE_BYTES", 100 * 1024 * 1024)
        max_text = _env_int(values, "MAX_EXTRACTED_TEXT_CHARS", 500)
        if min(max_inbound, max_download, max_outbound, max_text) <= 0:
            raise ValueError("media size and text limits must be positive")
        typing_interval = _env_float(values, "TYPING_INTERVAL_S", 10.0)
        typing_timeout = _env_float(values, "TYPING_IDLE_TIMEOUT_S", 1800.0)
        if typing_interval <= 0 or typing_timeout <= 0:
            raise ValueError("typing intervals must be positive")
        stream_delay = _env_float(values, "STREAM_FLUSH_DELAY_S", 0.5)
        stream_first_chars = _env_int(values, "STREAM_FIRST_FLUSH_CHARS", 80)
        stream_chars = _env_int(values, "STREAM_FLUSH_CHARS", 240)
        stream_min_chars = _env_int(values, "STREAM_MIN_FLUSH_CHARS", 12)
        stream_early_send = _env_bool(
            values,
            "STREAM_EARLY_SEND_ENABLED",
            False,
        )
        backend = values.get("MUSE_BACKEND", "gadget").strip().lower() or "gadget"
        if backend not in {"gadget", "web", "dual"}:
            raise ValueError("MUSE_BACKEND must be gadget, web, or dual")
        cookie_file_raw = values.get(
            "MUSE_WEB_COOKIE_FILE",
            "/data/cookies-muse.txt",
        ).strip()
        if not cookie_file_raw:
            raise ValueError("MUSE_WEB_COOKIE_FILE must not be empty")
        muse_web_cookie_file = Path(cookie_file_raw).expanduser().resolve(
            strict=False
        )
        muse_web_keepalive_s = _env_float(
            values,
            "MUSE_WEB_KEEPALIVE_S",
            600.0,
        )
        if muse_web_keepalive_s < 0:
            raise ValueError("MUSE_WEB_KEEPALIVE_S must not be negative")
        dual_chat_fallback = _env_bool(values, "DUAL_CHAT_FALLBACK", True)
        device_tools_enabled = _env_bool(values, "DEVICE_TOOLS", False)
        device_workdir_raw = values.get("DEVICE_TOOLS_WORKDIR", "").strip()
        device_workdir = (
            Path(device_workdir_raw).expanduser().resolve(strict=False)
            if device_workdir_raw
            else state_dir / "workspace"
        )
        if device_workdir.exists() and not device_workdir.is_dir():
            raise ValueError("DEVICE_TOOLS_WORKDIR must be a directory")
        device_timeout_ms = _env_int(
            values,
            "DEVICE_TOOLS_TIMEOUT_MS",
            DEFAULT_DEVICE_TOOL_TIMEOUT_MS,
        )
        if not 1 <= device_timeout_ms <= MAX_DEVICE_TOOL_TIMEOUT_MS:
            raise ValueError(
                f"DEVICE_TOOLS_TIMEOUT_MS must be 1..{MAX_DEVICE_TOOL_TIMEOUT_MS}"
            )
        device_output_bytes = _env_int(
            values,
            "DEVICE_TOOLS_OUTPUT_BYTES",
            MAX_DEVICE_TOOL_OUTPUT_BYTES,
        )
        if not 1 <= device_output_bytes <= MAX_DEVICE_TOOL_OUTPUT_BYTES:
            raise ValueError(
                "DEVICE_TOOLS_OUTPUT_BYTES must be "
                f"1..{MAX_DEVICE_TOOL_OUTPUT_BYTES}"
            )
        if (
            stream_delay <= 0
            or stream_min_chars < 1
            or stream_first_chars < stream_min_chars
            or stream_chars < stream_first_chars
        ):
            raise ValueError("stream flush settings are invalid")
        return cls(
            state_dir=state_dir,
            muse_credentials_dir=credentials,
            muse_session_id=session_id,
            muse_vm_id=(values.get("MUSE_VM_ID", "").strip() or None),
            wechat_owner_ids=_csv_set(values.get("WECHAT_OWNER_IDS", "")),
            wechat_api_base_url=api_url,
            wechat_cdn_base_url=cdn_url,
            push_host=push_host,
            push_port=push_port,
            log_level=log_level,
            debug=_env_bool(values, "BRIDGE_DEBUG", False),
            typing_interval_s=typing_interval,
            typing_idle_timeout_s=typing_timeout,
            max_inbound_file_bytes=max_inbound,
            max_download_bytes=max_download,
            max_outbound_file_bytes=max_outbound,
            max_extracted_text_chars=max_text,
            stt_enabled=_env_bool(values, "STT_ENABLED", False),
            stt_model_path=stt_path,
            stt_language=(values.get("STT_LANGUAGE", "").strip() or None),
            file_allowed_dirs=_path_list(values.get("WECHAT_FILE_ALLOWED_DIRS", "")),
            stream_flush_delay_s=stream_delay,
            stream_first_flush_chars=stream_first_chars,
            stream_flush_chars=stream_chars,
            stream_min_flush_chars=stream_min_chars,
            stream_early_send_enabled=stream_early_send,
            muse_backend=backend,
            muse_web_cookie_file=muse_web_cookie_file,
            muse_web_keepalive_s=muse_web_keepalive_s,
            dual_chat_fallback=dual_chat_fallback,
            device_tools_enabled=device_tools_enabled,
            device_tools_workdir=device_workdir,
            device_tools_timeout_ms=device_timeout_ms,
            device_tools_output_bytes=device_output_bytes,
        )

