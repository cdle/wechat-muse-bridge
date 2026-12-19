"""Rotating logs with a separate mode-0600 debug file for message payloads."""

from __future__ import annotations

import json
import logging
import os
import re
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any

from .config import Settings
from .storage import ensure_private_dir, ensure_private_file

PACKAGE_LOGGER = "wechat_muse_bridge"
MESSAGE_LOGGER = "wechat_muse_bridge.messages"
SENSITIVE_KEY_PARTS = (
    "token",
    "ticket",
    "authorization",
    "cookie",
    "secret",
    "aes",
    "encrypt_query_param",
    "full_url",
)
SDK_TOKEN_RE = re.compile(r"mgst_[A-Za-z0-9_-]{12,}")
BEARER_RE = re.compile(r"(?i)\bBearer\s+[A-Za-z0-9._~:/+-]+")
REFRESH_RE = re.compile(r"(?i)\bhatch_refresh:[A-Za-z0-9._~:/+-]+")
URL_QUERY_RE = re.compile(r"(https?://[^\s?#]+)\?[^\s]+")


class _PrivateRotatingFileHandler(RotatingFileHandler):
    def _open(self):
        file_path = Path(self.baseFilename)
        ensure_private_dir(file_path.parent)
        descriptor = os.open(
            file_path,
            os.O_WRONLY | os.O_CREAT | os.O_APPEND,
            0o600,
        )
        try:
            os.fchmod(descriptor, 0o600)
            return os.fdopen(
                descriptor,
                self.mode,
                encoding=self.encoding,
                errors=self.errors,
            )
        except BaseException:
            os.close(descriptor)
            raise


def _rotating_handler(path, level: int, backup_count: int) -> RotatingFileHandler:
    file_path = Path(path)
    ensure_private_dir(file_path.parent)
    file_path.touch(mode=0o600, exist_ok=True)
    ensure_private_file(file_path)
    handler = _PrivateRotatingFileHandler(
        file_path,
        maxBytes=5 * 1024 * 1024,
        backupCount=backup_count,
        encoding="utf-8",
    )
    handler.setLevel(level)
    handler.setFormatter(
        logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s")
    )
    ensure_private_file(Path(handler.baseFilename))
    return handler


def configure_logging(settings: Settings) -> None:
    settings.logs_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    for third_party_logger in ("websockets", "httpcore", "httpx", "musegadget"):
        logging.getLogger(third_party_logger).setLevel(logging.WARNING)
    package_logger = logging.getLogger(PACKAGE_LOGGER)
    package_logger.setLevel(logging.DEBUG)
    package_logger.propagate = False
    for handler in list(package_logger.handlers):
        package_logger.removeHandler(handler)
        handler.close()
    console = logging.StreamHandler()
    console.setLevel(getattr(logging, settings.log_level, logging.INFO))
    console.setFormatter(
        logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s")
    )
    package_logger.addHandler(console)
    package_logger.addHandler(
        _rotating_handler(
            settings.logs_dir / "bridge.log",
            getattr(logging, settings.log_level, logging.INFO),
            5,
        )
    )

    message_logger = logging.getLogger(MESSAGE_LOGGER)
    message_logger.propagate = False
    for handler in list(message_logger.handlers):
        message_logger.removeHandler(handler)
        handler.close()
    if settings.debug:
        message_logger.setLevel(logging.DEBUG)
        message_logger.addHandler(
            _rotating_handler(settings.logs_dir / "debug.log", logging.DEBUG, 3)
        )
    else:
        message_logger.setLevel(logging.CRITICAL + 1)


def _redact_string(value: str) -> str:
    redacted = SDK_TOKEN_RE.sub("[redacted-sdk-token]", value)
    redacted = BEARER_RE.sub("Bearer [redacted]", redacted)
    redacted = REFRESH_RE.sub("hatch_refresh:[redacted]", redacted)
    return URL_QUERY_RE.sub(r"\1?[redacted-query]", redacted)


def _redact_payload(value: Any) -> Any:
    if isinstance(value, dict):
        redacted = {}
        for key, item in value.items():
            lowered = str(key).lower()
            if any(part in lowered for part in SENSITIVE_KEY_PARTS):
                redacted[str(key)] = "[redacted]"
            else:
                redacted[str(key)] = _redact_payload(item)
        return redacted
    if isinstance(value, list):
        return [_redact_payload(item) for item in value]
    if isinstance(value, str):
        return _redact_string(value)
    return value


def debug_payload(direction: str, identifier: str, payload: Any) -> None:
    logger = logging.getLogger(MESSAGE_LOGGER)
    if not logger.isEnabledFor(logging.DEBUG):
        return
    try:
        encoded = json.dumps(
            _redact_payload(payload),
            ensure_ascii=False,
            separators=(",", ":"),
        )
    except (TypeError, ValueError):
        encoded = repr(payload)
    logger.debug(
        "direction=%s id=%s payload=%s",
        direction,
        identifier,
        encoded[:100_000],
    )

