from __future__ import annotations

import asyncio
import time
from pathlib import Path
from typing import Any

import pytest

from wechat_muse_bridge import runtime
from wechat_muse_bridge.bridge import (
    EVENT_JUST_RECONNECTED_KEY,
    EVENT_CONNECTION_AGE_MS_KEY,
    EVENT_MUSE_STATUS_KEY,
    EVENT_RECEIVED_AT_KEY,
    EVENT_RECEIVED_WALL_MS_KEY,
    EVENT_SEQ_GAP_KEY,
)
from wechat_muse_bridge.config import Settings
from wechat_muse_bridge.ilink_client import IlinkSession, PollCommit, PollFetch
from wechat_muse_bridge.storage import InboxFull, atomic_write_json, read_json


class FakeApi:
    def __init__(self, *, base_url: str, token: str | None = None) -> None:
        self.base_url = base_url
        self.token = token
        self.closed = False

    def set_session(self, token: str, base_url: str) -> None:
        self.token = token
        self.base_url = base_url

    async def close(self) -> None:
        self.closed = True


class FakePoller:
    def __init__(self, **kwargs: Any) -> None:
        self.reconciled = False

    def reconcile_recovered(self, pending: Any) -> None:
        self.reconciled = True

    async def fetch_once(self) -> PollFetch:
        await asyncio.sleep(0.05)
        return PollFetch(
            raw_messages=[],
            next_cursor="",
            poll_returned_at=time.monotonic(),
        )

    def process_fetch(
        self,
        fetch: PollFetch,
        owner_ids: Any,
        *,
        on_queued: Any = None,
    ) -> PollCommit:
        del owner_ids, on_queued
        return PollCommit(
            updated_cursor=True,
            poll_returned_at=fetch.poll_returned_at,
        )

    def rollback_uncommitted_cursor(self) -> None:
        return None


class FakeMuse:
    connected = True
    status = "connected"
    vm_id_current = "vm-test"
    device_id_current = "gadget-abcdef"

    def __init__(self, **kwargs: Any) -> None:
        self._never = asyncio.Event()
        self.closed = False

    async def events(self):
        await self._never.wait()
        if False:
            yield {}

    async def wait_connected(self) -> None:
        return None

    async def send_message(self, text: str, images: Any = ()) -> Any:
        raise AssertionError("runtime smoke test should not send messages")

    async def close(self) -> None:
        self.closed = True


def runtime_settings(tmp_path: Path) -> Settings:
    return Settings(
        state_dir=tmp_path,
        muse_credentials_dir=tmp_path / "muse",
        muse_session_id="session-fixed",
        muse_vm_id=None,
        wechat_owner_ids=frozenset({"owner"}),
        wechat_api_base_url="https://ilinkai.weixin.qq.com",
        wechat_cdn_base_url="https://novac2c.cdn.weixin.qq.com/c2c",
        push_host="127.0.0.1",
        push_port=0,
        log_level="INFO",
        debug=False,
        typing_interval_s=10,
        typing_idle_timeout_s=1800,
        max_inbound_file_bytes=1024,
        max_download_bytes=1024,
        max_outbound_file_bytes=1024,
        max_extracted_text_chars=100,
        stt_enabled=False,
        stt_model_path=None,
        stt_language=None,
        file_allowed_dirs=(),
    )


async def _start_service_until_heartbeat(
    settings: Settings,
    monkeypatch,
) -> tuple[asyncio.Task[int], asyncio.Event, dict[str, Any]]:
    settings.ensure_directories()
    atomic_write_json(
        settings.wechat_dir / "session.json",
        IlinkSession(
            bot_token="fixture",
            bot_id="bot-fixture",
            base_url="https://ilinkai.weixin.qq.com",
        ).to_dict(),
    )
    monkeypatch.setattr(runtime, "IlinkApi", FakeApi)
    monkeypatch.setattr(runtime, "IlinkPoller", FakePoller)
    monkeypatch.setattr(runtime, "MuseClient", FakeMuse)
    stop = asyncio.Event()
    service = asyncio.create_task(run_service_for_test(settings, stop))
    heartbeat: Any = None
    for _ in range(100):
        heartbeat = read_json(settings.state_dir / "heartbeat.json", None)
        if isinstance(heartbeat, dict) and heartbeat.get("ok") is True:
            break
        await asyncio.sleep(0.01)
    assert isinstance(heartbeat, dict)
    return service, stop, heartbeat


@pytest.mark.asyncio
async def test_run_service_wires_tasks_heartbeat_and_shutdown(
    tmp_path: Path,
    monkeypatch,
    capsys,
) -> None:
    settings = runtime_settings(tmp_path)
    service, stop, heartbeat = await _start_service_until_heartbeat(
        settings,
        monkeypatch,
    )
    assert heartbeat["muse_connected"] is True
    assert heartbeat["queue_pending"] == 0
    assert heartbeat["mcp_enabled"] is False
    assert heartbeat["mcp_server_enabled"] is False
    assert heartbeat["mcp_server_status"] == "disabled_by_flag"
    assert heartbeat["mcp_delivery_queued"] == 0
    assert heartbeat["mcp_batches_pending"] == 0
    assert heartbeat["mcp_batches_next_flush_at"] is None
    assert "MCP disabled by MCP_ENABLED" in capsys.readouterr().err
    stop.set()
    assert await asyncio.wait_for(service, timeout=3.0) == 0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "mcp_enabled_value",
    [None, "off"],
    ids=["unset", "off"],
)
async def test_mcp_switch_off_with_token_does_not_start_listener(
    tmp_path: Path,
    monkeypatch,
    capsys,
    mcp_enabled_value: str | None,
) -> None:
    token_fixture = "fixture-gadget-token-fixture"
    env = {
        "BRIDGE_STATE_DIR": str(tmp_path),
        "MUSE_SESSION_ID": "session-fixed",
        "WECHAT_OWNER_IDS": "owner",
        "PUSH_PORT": "0",
        "MCP_TOKEN": token_fixture,
    }
    if mcp_enabled_value is not None:
        env["MCP_ENABLED"] = mcp_enabled_value
    settings = Settings.from_env(env)

    def unexpected_server(**kwargs: Any) -> None:
        raise AssertionError("disabled MCP server must not be constructed")

    monkeypatch.setattr(runtime, "McpServer", unexpected_server)
    service, stop, heartbeat = await _start_service_until_heartbeat(
        settings,
        monkeypatch,
    )
    try:
        assert heartbeat["mcp_enabled"] is False
        assert heartbeat["mcp_server_enabled"] is False
        assert heartbeat["mcp_server_status"] == "disabled_by_flag"
        assert heartbeat["queue_pending"] == 0
        output = capsys.readouterr().err
        assert "MCP disabled by MCP_ENABLED" in output
        assert token_fixture not in output
    finally:
        stop.set()
        assert await asyncio.wait_for(service, timeout=3.0) == 0


@pytest.mark.asyncio
async def test_mcp_switch_on_without_token_stays_disabled_and_service_runs(
    tmp_path: Path,
    monkeypatch,
    capsys,
) -> None:
    settings = Settings.from_env(
        {
            "BRIDGE_STATE_DIR": str(tmp_path),
            "MUSE_SESSION_ID": "session-fixed",
            "WECHAT_OWNER_IDS": "owner",
            "PUSH_PORT": "0",
            "MCP_ENABLED": "on",
            "MCP_TOKEN": "",
        }
    )

    def unexpected_server(**kwargs: Any) -> None:
        raise AssertionError("MCP without a token must not be constructed")

    monkeypatch.setattr(runtime, "McpServer", unexpected_server)
    service, stop, heartbeat = await _start_service_until_heartbeat(
        settings,
        monkeypatch,
    )
    try:
        assert heartbeat["mcp_enabled"] is False
        assert heartbeat["mcp_server_enabled"] is False
        assert heartbeat["mcp_server_status"] == "disabled_no_token"
        output = capsys.readouterr().err
        assert "MCP_TOKEN is missing" in output
        assert "fail closed" in output
    finally:
        stop.set()
        assert await asyncio.wait_for(service, timeout=3.0) == 0


@pytest.mark.asyncio
async def test_mcp_switch_invalid_value_warns_and_stays_disabled(
    tmp_path: Path,
    monkeypatch,
    capsys,
) -> None:
    settings = Settings.from_env(
        {
            "BRIDGE_STATE_DIR": str(tmp_path),
            "MUSE_SESSION_ID": "session-fixed",
            "WECHAT_OWNER_IDS": "owner",
            "PUSH_PORT": "0",
            "MCP_ENABLED": "sometimes",
            "MCP_TOKEN": "fixture-token-fixture",
        }
    )
    assert settings.mcp_switch_invalid is True

    def unexpected_server(**kwargs: Any) -> None:
        raise AssertionError("invalid MCP switch must not start a server")

    monkeypatch.setattr(runtime, "McpServer", unexpected_server)
    service, stop, heartbeat = await _start_service_until_heartbeat(
        settings,
        monkeypatch,
    )
    try:
        assert heartbeat["mcp_enabled"] is False
        assert heartbeat["mcp_server_status"] == "disabled_by_flag"
        output = capsys.readouterr().err
        assert "MCP_ENABLED value is invalid" in output
        assert "MCP disabled by MCP_ENABLED" in output
    finally:
        stop.set()
        assert await asyncio.wait_for(service, timeout=3.0) == 0


@pytest.mark.asyncio
async def test_mcp_switch_on_with_token_starts_configured_server(
    tmp_path: Path,
    monkeypatch,
) -> None:
    token_fixture = "fixture-token-fixture"
    settings = Settings.from_env(
        {
            "BRIDGE_STATE_DIR": str(tmp_path),
            "MUSE_SESSION_ID": "session-fixed",
            "WECHAT_OWNER_IDS": "owner",
            "PUSH_PORT": "0",
            "MCP_ENABLED": "TRUE",
            "MCP_TOKEN": token_fixture,
            "MCP_PORT": "18766",
        }
    )
    instances: list[Any] = []

    class FakeMcpServer:
        def __init__(self, **kwargs: Any) -> None:
            self.kwargs = kwargs
            self.port = int(kwargs["port"])
            self.running = False
            instances.append(self)

        async def start(self) -> None:
            self.running = True

        async def stop(self) -> None:
            self.running = False

    monkeypatch.setattr(runtime, "McpServer", FakeMcpServer)
    service, stop, heartbeat = await _start_service_until_heartbeat(
        settings,
        monkeypatch,
    )
    try:
        assert heartbeat["mcp_enabled"] is True
        assert heartbeat["mcp_server_enabled"] is True
        assert heartbeat["mcp_server_status"] == "running"
        assert len(instances) == 1
        assert instances[0].kwargs["token"] == token_fixture
    finally:
        stop.set()
        assert await asyncio.wait_for(service, timeout=3.0) == 0
    assert instances[0].running is False


@pytest.mark.asyncio
async def test_poll_loop_starts_next_fetch_before_processing_previous_batch(
    tmp_path: Path,
) -> None:
    settings = runtime_settings(tmp_path)
    events = []
    second_started = asyncio.Event()
    release_second = asyncio.Event()
    processed = asyncio.Event()

    class PipelinePoller:
        def __init__(self) -> None:
            self.cursor = ""
            self.fetch_count = 0
            self.active = 0
            self.max_active = 0

        async def fetch_once(self) -> PollFetch:
            cursor = self.cursor
            self.fetch_count += 1
            call = self.fetch_count
            self.active += 1
            self.max_active = max(self.max_active, self.active)
            events.append(f"fetch_start:{call}:{cursor}")
            if call == 1:
                self.active -= 1
                self.cursor = "cursor-1"
                return PollFetch(
                    raw_messages=[{"message_id": "m-1"}],
                    next_cursor="cursor-1",
                    poll_returned_at=time.monotonic(),
                )
            second_started.set()
            await release_second.wait()
            self.active -= 1
            self.cursor = "cursor-2"
            return PollFetch(
                raw_messages=[],
                next_cursor="cursor-2",
                poll_returned_at=time.monotonic(),
            )

        def process_fetch(
            self,
            fetch: PollFetch,
            owner_ids: Any,
            *,
            on_queued: Any = None,
        ) -> PollCommit:
            del owner_ids
            events.append(f"process:{fetch.next_cursor}")
            if on_queued is not None:
                on_queued(
                    {
                        "id": "m-1",
                        "owner_id": "owner",
                        "context_token": "",
                    }
                )
            processed.set()
            return PollCommit(
                queued=[{"id": "m-1", "owner_id": "owner"}],
                updated_cursor=True,
                poll_returned_at=fetch.poll_returned_at,
            )

        def rollback_uncommitted_cursor(self) -> None:
            return None

    class Coordinator:
        wechat_logged_in = False
        last_safe_error: str | None = None

        def __init__(self) -> None:
            self.poll_return_at: float | None = None

        def notify_incoming(
            self,
            entry: dict[str, Any],
            *,
            poll_return_at: float | None = None,
        ) -> None:
            events.append(f"typing_trigger:{entry['id']}")
            self.poll_return_at = poll_return_at

    poller = PipelinePoller()
    coordinator = Coordinator()
    stop = asyncio.Event()
    loop = asyncio.create_task(
        runtime._poll_loop(
            settings=settings,
            poller=poller,  # type: ignore[arg-type]
            ilink=object(),  # type: ignore[arg-type]
            coordinator=coordinator,  # type: ignore[arg-type]
            stop=stop,
        )
    )
    await asyncio.wait_for(processed.wait(), timeout=1.0)
    assert second_started.is_set()
    assert poller.max_active == 1
    assert events[:4] == [
        "fetch_start:1:",
        "fetch_start:2:cursor-1",
        "process:cursor-1",
        "typing_trigger:m-1",
    ]
    assert isinstance(coordinator.poll_return_at, float)

    stop.set()
    release_second.set()
    await asyncio.wait_for(loop, timeout=1.0)


@pytest.mark.asyncio
async def test_poll_loop_pauses_before_prefetching_when_queue_has_no_capacity(
    tmp_path: Path,
) -> None:
    settings = runtime_settings(tmp_path)
    available = False

    class BackpressurePoller:
        def __init__(self) -> None:
            self.fetch_count = 0
            self.rollback_count = 0

        async def fetch_once(self) -> PollFetch:
            self.fetch_count += 1
            if self.fetch_count == 2:
                stop.set()
            return PollFetch(
                raw_messages=(
                    [{"message_id": "m-waiting"}]
                    if self.fetch_count == 1
                    else []
                ),
                next_cursor="cursor-1",
                poll_returned_at=time.monotonic(),
            )

        def has_capacity_for_fetch(self, fetch: PollFetch) -> bool:
            del fetch
            return available

        def process_fetch(
            self,
            fetch: PollFetch,
            owner_ids: Any,
            *,
            on_queued: Any = None,
        ) -> PollCommit:
            del owner_ids, on_queued
            assert self.fetch_count == 1
            if not available:
                raise InboxFull("fixture queue full")
            return PollCommit(poll_returned_at=fetch.poll_returned_at)

        def rollback_uncommitted_cursor(self) -> None:
            self.rollback_count += 1

    class BackpressureInbox:
        def has_capacity(self) -> bool:
            nonlocal available
            available = True
            return True

    class Coordinator:
        wechat_logged_in = False
        last_safe_error: str | None = None

        def __init__(self) -> None:
            self.inbox = BackpressureInbox()

        def notify_incoming(
            self,
            entry: dict[str, Any],
            *,
            poll_return_at: float | None = None,
        ) -> None:
            del entry, poll_return_at

    stop = asyncio.Event()
    poller = BackpressurePoller()
    coordinator = Coordinator()
    await asyncio.wait_for(
        runtime._poll_loop(
            settings=settings,
            poller=poller,  # type: ignore[arg-type]
            ilink=object(),  # type: ignore[arg-type]
            coordinator=coordinator,  # type: ignore[arg-type]
            stop=stop,
        ),
        timeout=1.0,
    )
    assert poller.rollback_count == 1
    assert poller.fetch_count == 2
    assert coordinator.last_safe_error is None


@pytest.mark.asyncio
async def test_muse_loop_annotates_receive_time_reconnect_and_seq_gap() -> None:
    class InstrumentedMuse:
        status = "connected"
        reconnect_count = 0
        connected_at = time.monotonic() - 0.2

        async def events(self):
            yield {"event": "delta.text_append", "seq": 10, "payload": {}}
            self.reconnect_count = 1
            yield {"event": "message.assistant", "seq": 13, "payload": {}}

    queue: asyncio.Queue = asyncio.Queue()
    stop = asyncio.Event()
    await runtime._muse_loop(
        muse=InstrumentedMuse(),
        event_queue=queue,
        stop=stop,
    )
    first = queue.get_nowait()
    second = queue.get_nowait()
    assert isinstance(first[EVENT_RECEIVED_AT_KEY], float)
    assert isinstance(second[EVENT_RECEIVED_AT_KEY], float)
    assert isinstance(first[EVENT_RECEIVED_WALL_MS_KEY], int)
    assert isinstance(second[EVENT_RECEIVED_WALL_MS_KEY], int)
    assert first[EVENT_MUSE_STATUS_KEY] == "connected"
    assert first[EVENT_JUST_RECONNECTED_KEY] is False
    assert isinstance(first[EVENT_CONNECTION_AGE_MS_KEY], int)
    assert first[EVENT_CONNECTION_AGE_MS_KEY] >= 0
    assert first.get(EVENT_SEQ_GAP_KEY) is None
    assert second[EVENT_MUSE_STATUS_KEY] == "connected"
    assert second[EVENT_JUST_RECONNECTED_KEY] is True
    assert second[EVENT_SEQ_GAP_KEY] == 3


async def run_service_for_test(settings: Settings, stop: asyncio.Event) -> int:
    return await runtime.run_service(settings, stop_event=stop)

