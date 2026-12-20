from __future__ import annotations

import logging
import os
import time
from pathlib import Path

import pytest

from wechat_muse_bridge.cli import main
from wechat_muse_bridge.config import Settings
from wechat_muse_bridge.logging_setup import configure_logging, debug_payload
from wechat_muse_bridge.storage import atomic_write_json


def base_env(tmp_path: Path) -> dict[str, str]:
    return {
        "BRIDGE_STATE_DIR": str(tmp_path),
        "MUSE_SESSION_ID": "session-fixture",
        "PUSH_PORT": "0",
        "LOG_LEVEL": "INFO",
    }


def test_doctor_and_healthcheck(tmp_path: Path, monkeypatch, capsys) -> None:
    for key, value in base_env(tmp_path).items():
        monkeypatch.setenv(key, value)
    monkeypatch.delenv("WECHAT_OWNER_IDS", raising=False)
    assert main(["doctor"]) == 0
    output = capsys.readouterr().out
    assert "WECHAT_OWNER_IDS 为空" in output
    assert main(["healthcheck"]) == 1
    atomic_write_json(
        tmp_path / "heartbeat.json",
        {"ok": True, "timestamp": time.time()},
    )
    assert main(["healthcheck", "--max-age", "90"]) == 0
    atomic_write_json(
        tmp_path / "heartbeat.json",
        {"ok": True, "timestamp": time.time() - 100},
    )
    assert main(["healthcheck", "--max-age", "90"]) == 1

    monkeypatch.setenv("MUSE_BACKEND", "dual")
    assert main(["doctor"]) == 0
    dual_output = capsys.readouterr().out
    assert "Muse 后端：dual" in dual_output
    assert "Muse 凭据：不可用" in dual_output
    assert "Muse 网页 cookies：缺失" in dual_output

    fake_mcp_token = "gvwbkid-mcp-doctor-must-not-print"
    monkeypatch.setenv("MCP_TOKEN", fake_mcp_token)
    assert main(["doctor"]) == 0
    mcp_output = capsys.readouterr().out
    assert "MCP：关闭" in mcp_output
    assert fake_mcp_token not in mcp_output

    monkeypatch.setenv("MCP_ENABLED", "on")
    assert main(["doctor"]) == 0
    mcp_output = capsys.readouterr().out
    assert "MCP：开启" in mcp_output
    assert fake_mcp_token not in mcp_output


def test_run_refuses_missing_owner_whitelist(tmp_path: Path, monkeypatch) -> None:
    for key, value in base_env(tmp_path).items():
        monkeypatch.setenv(key, value)
    monkeypatch.delenv("WECHAT_OWNER_IDS", raising=False)
    assert main(["run"]) == 2


def test_stream_flush_defaults_and_validation(tmp_path: Path) -> None:
    env = base_env(tmp_path)
    settings = Settings.from_env(env)
    assert settings.stream_flush_delay_s == 0.5
    assert settings.stream_first_flush_chars == 80
    assert settings.stream_flush_chars == 240
    assert settings.stream_min_flush_chars == 12
    assert settings.stream_early_send_enabled is False

    early = dict(env)
    early["STREAM_EARLY_SEND_ENABLED"] = "1"
    assert Settings.from_env(early).stream_early_send_enabled is True

    invalid = dict(env)
    invalid["STREAM_MIN_FLUSH_CHARS"] = "100"
    try:
        Settings.from_env(invalid)
    except ValueError as exc:
        assert "stream flush settings" in str(exc)
    else:
        raise AssertionError("invalid stream flush settings were accepted")


def test_pending_queue_limit_defaults_and_validation(tmp_path: Path) -> None:
    env = base_env(tmp_path)
    settings = Settings.from_env(env)
    assert settings.max_queue_pending == 2000

    bounded = dict(env)
    bounded["MAX_QUEUE_PENDING"] = "50"
    assert Settings.from_env(bounded).max_queue_pending == 50

    for invalid_value in ("0", "100001", "not-a-number"):
        invalid = dict(env)
        invalid["MAX_QUEUE_PENDING"] = invalid_value
        with pytest.raises(ValueError):
            Settings.from_env(invalid)


def test_debug_payload_is_separate_and_private(tmp_path: Path) -> None:
    env = base_env(tmp_path)
    env["BRIDGE_DEBUG"] = "0"
    settings = Settings.from_env(env)
    assert settings.typing_idle_timeout_s == 1800
    settings.ensure_directories()
    configure_logging(settings)
    for name in ("websockets", "httpcore", "httpx", "musegadget"):
        assert logging.getLogger(name).level >= logging.WARNING
    debug_payload("inbound", "id-1", {"text": "hidden fixture"})
    assert not (settings.logs_dir / "debug.log").exists()

    debug_env = dict(env)
    debug_env["BRIDGE_DEBUG"] = "1"
    debug_settings = Settings.from_env(debug_env)
    configure_logging(debug_settings)
    fake_sdk_value = "mg" + "st_" + ("x" * 24)
    debug_payload(
        "inbound",
        "id-2",
        {
            "text": "visible fixture " + fake_sdk_value,
            "context_token": "context-token-must-not-appear",
            "media": {"aes_key": "aes-key-must-not-appear"},
        },
    )
    for handler in logging.getLogger("wechat_muse_bridge.messages").handlers:
        handler.flush()
    debug_file = debug_settings.logs_dir / "debug.log"
    assert debug_file.exists()
    debug_content = debug_file.read_text(encoding="utf-8")
    assert "visible fixture" in debug_content
    assert fake_sdk_value not in debug_content
    assert "context-token-must-not-appear" not in debug_content
    assert "aes-key-must-not-appear" not in debug_content
    assert os.stat(debug_file).st_mode & 0o077 == 0
    configure_logging(debug_settings.__class__.from_env(base_env(tmp_path)))

