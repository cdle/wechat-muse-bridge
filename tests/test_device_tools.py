from __future__ import annotations

import asyncio
import base64
import contextlib
import hashlib
import json
import logging
import time
from pathlib import Path
from typing import Any, Dict

import pytest
from musegadget.link_client import (
    MAX_CONTROL_MESSAGE_BYTES,
    MessageDecoder,
    encode_message,
)

from wechat_muse_bridge import __version__
from wechat_muse_bridge.config import Settings
from wechat_muse_bridge.device_tools import DeviceToolExecutor
from wechat_muse_bridge.dual_client import DualMuseClient
from wechat_muse_bridge.muse_client import (
    GadgetMuseBackend,
    MuseCredentials,
    MuseVM,
    build_gadget_session,
)
from wechat_muse_bridge.muse_web import WebMuseBackend
from wechat_muse_bridge.runtime import make_muse_client


def make_executor(
    tmp_path: Path,
    *,
    timeout_ms: int = 120_000,
    output_bytes: int = 96 * 1024,
) -> DeviceToolExecutor:
    return DeviceToolExecutor(
        workdir=tmp_path / "workspace",
        timeout_ms=timeout_ms,
        output_bytes=output_bytes,
    )


def credentials(tmp_path: Path) -> MuseCredentials:
    return MuseCredentials(
        directory=tmp_path / "muse",
        access_token="access-fixture",
        refresh_token="refresh-fixture",
        device_id="gadget-abcdef",
        identity_mac="00:11:22:33:44:55",
        sdk_token="sdk-fixture",
        sdk_token_hint="sdk-fixture",
        api_url="https://api.muse.ai",
        noise_host="hatch.metaaivm.com",
        saved_at=1.0,
        preferred_vm_id=None,
    )


def vm() -> MuseVM:
    return MuseVM(
        vm_id="vm-fixture",
        name="vm-fixture",
        ws_url="wss://vm-fixture.metaaivm.com/v1/noise",
        auth_token="vm-auth-fixture",
        is_default=True,
    )


def settings_env(tmp_path: Path, *, backend: str = "gadget") -> Dict[str, str]:
    return {
        "BRIDGE_STATE_DIR": str(tmp_path),
        "MUSE_SESSION_ID": "session-fixture",
        "WECHAT_OWNER_IDS": "owner-fixture",
        "PUSH_PORT": "0",
        "MUSE_BACKEND": backend,
    }


@contextlib.contextmanager
def capture_device_tool_logs():
    messages = []

    class Capture(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            messages.append(record.getMessage())

    logger = logging.getLogger("wechat_muse_bridge.device_tools")
    handler = Capture()
    previous_level = logger.level
    logger.setLevel(logging.INFO)
    logger.addHandler(handler)
    try:
        yield messages
    finally:
        logger.removeHandler(handler)
        logger.setLevel(previous_level)


def test_device_tool_specs_match_the_four_official_commands(tmp_path: Path) -> None:
    specs = make_executor(tmp_path).specs()
    assert set(specs) == {"system.run", "file.read", "file.write", "device.health"}
    assert specs["system.run"]["required"]["command"]["type"] == "string"
    assert specs["system.run"]["optional"]["timeout_ms"]["type"] == "integer"
    assert specs["file.read"]["required"]["path"]["type"] == "string"
    assert specs["file.write"]["required"]["data_b64"]["type"] == "string"
    assert specs["file.write"]["optional"]["final"]["type"] == "boolean"
    assert specs["device.health"]["required"] == {}


@pytest.mark.asyncio
async def test_enabled_gadget_session_encodes_link_register_for_all_tools(
    tmp_path: Path,
) -> None:
    executor = make_executor(tmp_path)
    session = build_gadget_session(
        credentials(tmp_path),
        vm(),
        device_tools=executor,
    )
    assert session._register_device is True
    assert set(session._device.commands) == {
        "system.run",
        "file.read",
        "file.write",
        "device.health",
    }

    message = session._device.register_message("register-fixture")
    encoded = encode_message(message)
    assert len(encoded) <= MAX_CONTROL_MESSAGE_BYTES
    decoder = MessageDecoder()
    assert decoder.feed(encoded[:7]) == []
    decoded = decoder.feed(encoded[7:])
    decoder.check()
    assert decoded == [message]
    assert decoded[0]["method"] == "link.register"
    assert decoded[0]["params"]["commands_v2"] == executor.specs()


@pytest.mark.asyncio
async def test_disabled_gadget_session_does_not_announce_device_tools(
    tmp_path: Path,
) -> None:
    session = build_gadget_session(credentials(tmp_path), vm())
    assert session._register_device is False
    assert session._device.commands == {}
    result = session._run_command("system.run", {"command": "echo no"}, None)
    assert result == {
        "ok": False,
        "error": "device commands are disabled in wechat-muse-bridge",
    }


@pytest.mark.asyncio
async def test_sdk_link_invoke_dispatches_tool_and_returns_link_result(
    tmp_path: Path,
) -> None:
    executor = make_executor(tmp_path)
    session = build_gadget_session(
        credentials(tmp_path),
        vm(),
        device_tools=executor,
    )
    replies: "asyncio.Queue[Dict[str, Any]]" = asyncio.Queue()

    async def capture(message: Dict[str, Any]) -> None:
        await replies.put(message)

    session.send = capture  # type: ignore[method-assign]
    session._handle(
        {
            "method": "link.invoke",
            "id": "invoke-fixture",
            "command": "system.run",
            "params": {"command": "printf bridge-device-tool"},
            "timeout_ms": 5000,
        }
    )
    reply = await asyncio.wait_for(replies.get(), timeout=3.0)
    assert reply["method"] == "link.result"
    assert reply["id"] == "invoke-fixture"
    assert reply["ok"] is True
    assert reply["payload"]["stdout"] == "bridge-device-tool"
    assert reply["payload"]["exit_code"] == 0
    assert "bridge-device-tool" in json.dumps(reply)
    if session._tasks:
        await asyncio.gather(*list(session._tasks), return_exceptions=True)


def test_system_run_returns_stdout_stderr_and_exit_code(tmp_path: Path) -> None:
    executor = make_executor(tmp_path)
    success = executor.run("system.run", {"command": "printf hello"})
    assert success["ok"] is True
    assert success["payload"]["stdout"] == "hello"
    assert success["payload"]["stderr"] == ""
    assert success["payload"]["exit_code"] == 0
    assert success["payload"]["timed_out"] is False
    assert success["payload"]["truncated"] is False
    assert isinstance(success["payload"]["duration_ms"], int)

    failure = executor.run(
        "system.run",
        {"command": "printf problem >&2; exit 7"},
    )
    assert failure["ok"] is True
    assert failure["payload"]["stdout"] == ""
    assert failure["payload"]["stderr"] == "problem"
    assert failure["payload"]["exit_code"] == 7


def test_system_run_timeout_kills_process_group_and_returns_payload(
    tmp_path: Path,
) -> None:
    executor = make_executor(tmp_path, timeout_ms=120)
    started = time.monotonic()
    result = executor.run("system.run", {"command": "sleep 10"})
    elapsed = time.monotonic() - started
    assert result["ok"] is True
    assert result["payload"]["timed_out"] is True
    assert result["payload"]["exit_code"] != 0
    assert elapsed < 2.5


def test_system_run_enforces_configured_output_limit(tmp_path: Path) -> None:
    executor = make_executor(tmp_path, output_bytes=1024)
    result = executor.run(
        "system.run",
        {"command": "yes x | head -c 5000"},
    )
    assert result["ok"] is True
    assert result["payload"]["truncated"] is True
    assert len(result["payload"]["stdout"]) <= 1024
    assert len(json.dumps(result["payload"]["stdout"])) - 2 <= 1024


def test_system_run_uses_workspace_and_does_not_create_unknown_cwd(
    tmp_path: Path,
) -> None:
    executor = make_executor(tmp_path)
    child = executor.workdir / "child"
    child.mkdir()
    result = executor.run("system.run", {"command": "pwd", "cwd": "child"})
    assert result["ok"] is True
    assert Path(result["payload"]["stdout"].strip()).resolve() == child.resolve()

    missing = executor.workdir / "missing"
    failed = executor.run(
        "system.run",
        {"command": "pwd", "cwd": str(missing)},
    )
    assert failed["ok"] is False
    assert not missing.exists()


def test_system_run_logs_do_not_include_command_or_output(tmp_path: Path) -> None:
    executor = make_executor(tmp_path)
    command_marker = "command-secret-marker"
    output_marker = "output-secret-marker"
    with capture_device_tool_logs() as messages:
        result = executor.run(
            "system.run",
            {"command": f"printf {output_marker} # {command_marker}"},
        )
    rendered = "\n".join(messages)
    assert result["ok"] is True
    assert output_marker not in rendered
    assert command_marker not in rendered
    assert "tool=system.run" in rendered


def test_file_write_chunks_and_file_read_round_trip_without_excerpt_logs(
    tmp_path: Path,
) -> None:
    executor = make_executor(tmp_path)
    destination = tmp_path / "nested" / "payload.bin"
    payload = b"hello file tool\nsecond line\n"
    first = payload[:11]
    second = payload[11:]

    written = executor.run(
        "file.write",
        {
            "path": str(destination),
            "data_b64": base64.b64encode(first).decode("ascii"),
            "offset": 0,
            "final": False,
            "create_parents": True,
        },
    )
    assert written["ok"] is True
    assert written["payload"] == {
        "path": str(destination),
        "received": len(first),
        "complete": False,
    }

    completed = executor.run(
        "file.write",
        {
            "path": str(destination),
            "data_b64": base64.b64encode(second).decode("ascii"),
            "offset": len(first),
            "final": True,
            "sha256": hashlib.sha256(payload).hexdigest(),
        },
    )
    assert completed["ok"] is True
    assert completed["payload"] == {
        "path": str(destination),
        "size": len(payload),
        "sha256": hashlib.sha256(payload).hexdigest(),
        "complete": True,
    }
    assert destination.read_bytes() == payload
    assert list(destination.parent.glob(".wmb-*.part")) == []

    read_one = executor.run(
        "file.read",
        {"path": str(destination), "offset": 0, "limit": 7},
    )
    assert read_one["ok"] is True
    assert base64.b64decode(read_one["payload"]["data_b64"]) == payload[:7]
    assert read_one["payload"]["next_offset"] == 7
    assert read_one["payload"]["eof"] is False

    read_rest = executor.run(
        "file.read",
        {"path": str(destination), "offset": 7, "limit": 65536},
    )
    assert read_rest["ok"] is True
    assert base64.b64decode(read_rest["payload"]["data_b64"]) == payload[7:]
    assert read_rest["payload"]["next_offset"] == len(payload)
    assert read_rest["payload"]["eof"] is True
    with capture_device_tool_logs() as messages:
        logged = executor.run(
            "file.read",
            {"path": str(destination), "offset": 0, "limit": 7},
        )
    rendered = "\n".join(messages)
    assert logged["ok"] is True
    assert "hello file tool" not in rendered
    assert base64.b64encode(payload).decode("ascii") not in rendered
    assert "tool=file.read" in rendered


def test_file_write_checksum_failure_discards_partial(tmp_path: Path) -> None:
    executor = make_executor(tmp_path)
    destination = tmp_path / "bad.bin"
    result = executor.run(
        "file.write",
        {
            "path": str(destination),
            "data_b64": base64.b64encode(b"content").decode("ascii"),
            "final": True,
            "sha256": "0" * 64,
        },
    )
    assert result["ok"] is False
    assert "sha256 mismatch" in result["error"]
    assert not destination.exists()
    assert list(tmp_path.glob(".wmb-*.part")) == []


def test_file_write_overwrite_false_preserves_existing_file(tmp_path: Path) -> None:
    executor = make_executor(tmp_path)
    destination = tmp_path / "existing.txt"
    destination.write_text("old", encoding="utf-8")
    result = executor.run(
        "file.write",
        {
            "path": str(destination),
            "data_b64": base64.b64encode(b"new").decode("ascii"),
            "final": True,
            "overwrite": False,
        },
    )
    assert result["ok"] is False
    assert "overwrite is false" in result["error"]
    assert destination.read_text(encoding="utf-8") == "old"
    assert list(tmp_path.glob(".wmb-*.part")) == []


def test_file_tools_validate_offsets_paths_and_chunk_sizes(tmp_path: Path) -> None:
    executor = make_executor(tmp_path)
    assert executor.run("file.read", {"path": "relative.txt"})["ok"] is False

    destination = tmp_path / "offset.bin"
    too_large = executor.run(
        "file.write",
        {
            "path": str(destination),
            "data_b64": base64.b64encode(b"x" * (64 * 1024 + 1)).decode("ascii"),
            "final": True,
        },
    )
    assert too_large["ok"] is False
    assert "chunk larger" in too_large["error"]

    first = executor.run(
        "file.write",
        {
            "path": str(destination),
            "data_b64": base64.b64encode(b"abc").decode("ascii"),
        },
    )
    assert first["ok"] is True
    mismatch = executor.run(
        "file.write",
        {
            "path": str(destination),
            "data_b64": base64.b64encode(b"def").decode("ascii"),
            "offset": 2,
            "final": True,
        },
    )
    assert mismatch["ok"] is False
    assert "expected offset" in mismatch["error"]


def test_device_health_reports_basic_host_and_version_fields(tmp_path: Path) -> None:
    executor = make_executor(tmp_path)
    result = executor.run("device.health", {})
    assert result["ok"] is True
    payload = result["payload"]
    assert payload["version"] == __version__
    assert isinstance(payload["hostname"], str)
    assert payload["hostname"]
    assert set(payload["disk_gb"]) == {"total", "free"}


def test_device_tool_config_defaults_custom_values_and_validation(
    tmp_path: Path,
) -> None:
    defaults = Settings.from_env(settings_env(tmp_path))
    assert defaults.device_tools_enabled is False
    assert defaults.device_workspace_dir == tmp_path / "workspace"
    assert defaults.device_tools_timeout_ms == 120_000
    assert defaults.device_tools_output_bytes == 96 * 1024

    custom_workspace = tmp_path / "custom-workspace"
    env = settings_env(tmp_path)
    env.update(
        {
            "DEVICE_TOOLS": "on",
            "DEVICE_TOOLS_WORKDIR": str(custom_workspace),
            "DEVICE_TOOLS_TIMEOUT_MS": "45000",
            "DEVICE_TOOLS_OUTPUT_BYTES": "4096",
        }
    )
    configured = Settings.from_env(env)
    assert configured.device_tools_enabled is True
    assert configured.device_workspace_dir == custom_workspace
    assert configured.device_tools_timeout_ms == 45_000
    assert configured.device_tools_output_bytes == 4096

    for key, value in (
        ("DEVICE_TOOLS", "maybe"),
        ("DEVICE_TOOLS_TIMEOUT_MS", "0"),
        ("DEVICE_TOOLS_TIMEOUT_MS", "600001"),
        ("DEVICE_TOOLS_OUTPUT_BYTES", "0"),
        ("DEVICE_TOOLS_OUTPUT_BYTES", str(96 * 1024 + 1)),
    ):
        invalid = settings_env(tmp_path)
        invalid[key] = value
        with pytest.raises(ValueError):
            Settings.from_env(invalid)

    not_a_directory = tmp_path / "file"
    not_a_directory.write_text("fixture", encoding="utf-8")
    invalid = settings_env(tmp_path)
    invalid["DEVICE_TOOLS_WORKDIR"] = str(not_a_directory)
    with pytest.raises(ValueError):
        Settings.from_env(invalid)


@pytest.mark.asyncio
async def test_make_muse_client_enables_tools_only_for_gadget_capable_modes(
    tmp_path: Path,
) -> None:
    enabled = settings_env(tmp_path, backend="gadget")
    enabled["DEVICE_TOOLS"] = "on"
    gadget = make_muse_client(Settings.from_env(enabled))
    assert isinstance(gadget._backend, GadgetMuseBackend)
    assert gadget._backend._device_tools is not None
    await gadget.close()

    disabled_env = settings_env(tmp_path / "disabled", backend="gadget")
    disabled = make_muse_client(Settings.from_env(disabled_env))
    assert isinstance(disabled._backend, GadgetMuseBackend)
    assert disabled._backend._device_tools is None
    await disabled.close()

    dual_env = settings_env(tmp_path / "dual", backend="dual")
    dual_env["DEVICE_TOOLS"] = "on"
    dual = make_muse_client(Settings.from_env(dual_env))
    assert isinstance(dual, DualMuseClient)
    assert isinstance(dual._primary._backend, GadgetMuseBackend)
    assert dual._primary._backend._device_tools is not None
    assert isinstance(dual._fallback._backend, WebMuseBackend)
    assert not hasattr(dual._fallback._backend, "_device_tools")
    await dual.close()

    web_env = settings_env(tmp_path / "web", backend="web")
    web_env["DEVICE_TOOLS"] = "on"
    web = make_muse_client(Settings.from_env(web_env))
    assert isinstance(web._backend, WebMuseBackend)
    assert not hasattr(web._backend, "_device_tools")
    await web.close()


@pytest.mark.asyncio
async def test_gadget_backend_waits_for_registration_only_when_tools_enabled(
    tmp_path: Path,
) -> None:
    class ReadySession:
        def __init__(self) -> None:
            self.transport_calls = 0
            self.registration_calls = 0

        async def wait_transport_ready(self, timeout: float = 20.0) -> None:
            self.transport_calls += 1

        async def wait_registered(self, timeout: float = 20.0) -> None:
            self.registration_calls += 1

    enabled_session = ReadySession()
    enabled = GadgetMuseBackend(
        tmp_path / "muse-enabled",
        device_tools=make_executor(tmp_path),
    )
    await enabled.wait_session_ready(enabled_session)
    assert enabled_session.registration_calls == 1
    assert enabled_session.transport_calls == 0

    disabled_session = ReadySession()
    disabled = GadgetMuseBackend(tmp_path / "muse-disabled")
    await disabled.wait_session_ready(disabled_session)
    assert disabled_session.registration_calls == 0
    assert disabled_session.transport_calls == 1
