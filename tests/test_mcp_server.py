from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

import httpx
import pytest

from wechat_muse_bridge.config import Settings
from wechat_muse_bridge.dual_client import DualMuseClient
from wechat_muse_bridge.mcp_batches import McpBatchService, McpBatchStore
from wechat_muse_bridge.mcp_delivery import (
    McpDeliveryService,
    McpDeliveryStore,
)
from wechat_muse_bridge.mcp_server import McpServer
from wechat_muse_bridge.muse_client import (
    MuseAck,
    MuseSendRejected,
    MuseSendUncertain,
)
from wechat_muse_bridge.storage import atomic_write_json, read_json

TOKEN = "fixture-mcp-token-0123456789abcdef"
DEFAULT_SESSION = "11111111-1111-4111-8111-111111111111"
OTHER_SESSION = "22222222-2222-4222-8222-222222222222"


class FakeMuse:
    def __init__(
        self,
        *,
        connected: bool = True,
        channel: str = "gadget",
    ) -> None:
        self.connected = connected
        self.channel = channel
        self.calls: List[Dict[str, Any]] = []
        self.errors: List[BaseException] = []
        self.block: Optional[asyncio.Event] = None
        self.started = False

    async def send_message_to_session(
        self,
        session_id: str,
        text: str,
    ) -> MuseAck:
        self.calls.append({"session_id": session_id, "text": text})
        self.started = True
        if self.block is not None:
            await self.block.wait()
        if self.errors:
            raise self.errors.pop(0)
        return MuseAck(
            message_id=f"ack-{len(self.calls)}",
            session_id=session_id,
            raw={"channel": self.channel},
            channel=self.channel,
        )


class DualEndpoint:
    def __init__(self, name: str) -> None:
        self.backend_name = name
        self.session_id = DEFAULT_SESSION
        self.connected = True
        self.status = "connected"
        self.sent: List[Dict[str, Any]] = []
        self.errors: List[BaseException] = []

    async def send_message(
        self,
        text: str,
        images: Any = (),
        *,
        session_id: Optional[str] = None,
    ) -> MuseAck:
        del images
        target = session_id or DEFAULT_SESSION
        self.sent.append({"session_id": target, "text": text})
        if self.errors:
            raise self.errors.pop(0)
        return MuseAck(
            message_id=f"ack-{self.backend_name}-{len(self.sent)}",
            session_id=target,
            raw={},
        )

    async def close(self) -> None:
        return None

    def stop(self) -> None:
        return None


def _delivery_service(
    tmp_path: Path,
    muse: FakeMuse,
    *,
    request_timeout_s: float = 2.0,
    max_records: int = 100,
    max_attempts: int = 5,
    offline_retry_s: float = 0.02,
    default_session_id: Optional[str] = DEFAULT_SESSION,
    on_default_session_send: Optional[Callable[[], None]] = None,
) -> McpDeliveryService:
    store = McpDeliveryStore(
        tmp_path / "mcp" / "deliveries",
        max_records=max_records,
        terminal_ttl_s=3600,
    )
    return McpDeliveryService(
        muse=muse,
        store=store,
        request_timeout_s=request_timeout_s,
        max_attempts=max_attempts,
        default_session_id=default_session_id,
        on_default_session_send=on_default_session_send,
        retry_base_s=0.02,
        retry_max_s=0.05,
        offline_retry_s=offline_retry_s,
    )


def _batch_service(
    tmp_path: Path,
    delivery: McpDeliveryService,
    *,
    request_timeout_s: float = 2.0,
) -> McpBatchService:
    store = McpBatchStore(
        tmp_path / "mcp" / "batches",
        max_records=100,
        terminal_ttl_s=3600,
    )
    return McpBatchService(
        delivery=delivery,
        store=store,
        max_messages=50,
        max_chars=32000,
        request_timeout_s=request_timeout_s,
        retry_base_s=0.02,
        retry_max_s=0.05,
    )


@contextlib.asynccontextmanager
async def running_mcp(
    tmp_path: Path,
    muse: FakeMuse,
    *,
    rate_limit_per_minute: int = 100,
    max_concurrency: int = 8,
    max_body_bytes: int = 64 * 1024,
    max_text_chars: int = 1000,
    request_timeout_s: float = 2.0,
    delivery: Optional[McpDeliveryService] = None,
    batches: Optional[McpBatchService] = None,
    health_handler: Optional[Callable[[], Dict[str, Any]]] = None,
):
    service = delivery or _delivery_service(
        tmp_path,
        muse,
        request_timeout_s=request_timeout_s,
    )
    await service.start()
    batch_service = batches or _batch_service(
        tmp_path,
        service,
        request_timeout_s=request_timeout_s,
    )
    await batch_service.start()
    server = McpServer(
        host="127.0.0.1",
        port=0,
        token=TOKEN,
        batches=batch_service,
        health_handler=health_handler or (
            lambda: {
                "ok": True,
                "muse_connected": muse.connected,
                "muse_chat_channel": muse.channel,
            }
        ),
        default_session_id=DEFAULT_SESSION,
        max_body_bytes=max_body_bytes,
        max_text_chars=max_text_chars,
        max_concurrency=max_concurrency,
        rate_limit_per_minute=rate_limit_per_minute,
        request_timeout_s=request_timeout_s,
    )
    await server.start()
    try:
        yield service, server
    finally:
        await server.stop()
        await batch_service.stop()
        await service.stop()


def _headers(token: Optional[str] = TOKEN) -> Dict[str, str]:
    headers = {
        "Accept": "application/json, text/event-stream",
        "Content-Type": "application/json",
        "MCP-Protocol-Version": "2025-11-25",
    }
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    return headers


async def _rpc(
    client: httpx.AsyncClient,
    payload: Dict[str, Any],
    *,
    token: Optional[str] = TOKEN,
) -> httpx.Response:
    return await client.post(
        "/mcp",
        json=payload,
        headers=_headers(token),
    )


async def _tool_call(
    client: httpx.AsyncClient,
    name: str,
    arguments: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    response = await _rpc(
        client,
        {
            "jsonrpc": "2.0",
            "id": "tool-call",
            "method": "tools/call",
            "params": {
                "name": name,
                "arguments": arguments or {},
            },
        },
    )
    assert response.status_code == 200
    return response.json()["result"]


async def _wait_for(
    predicate: Callable[[], bool],
    *,
    timeout: float = 2.0,
) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() >= deadline:
            raise AssertionError("condition did not become true in time")
        await asyncio.sleep(0.01)


def test_mcp_settings_fail_closed_and_validate_bounds(tmp_path: Path) -> None:
    env = {
        "BRIDGE_STATE_DIR": str(tmp_path),
        "MUSE_SESSION_ID": DEFAULT_SESSION,
        "PUSH_PORT": "8765",
    }
    settings = Settings.from_env(env)
    assert settings.mcp_switch_enabled is False
    assert settings.mcp_switch_invalid is False
    assert settings.mcp_enabled is False
    assert settings.mcp_host == "127.0.0.1"
    assert settings.mcp_port == 8766
    assert settings.mcp_batch_max_messages == 50
    assert settings.mcp_batch_max_chars == 32000
    assert TOKEN not in repr(settings)

    enabled = dict(env)
    enabled["MCP_TOKEN"] = TOKEN
    enabled["MCP_HOST"] = "0.0.0.0"
    configured = Settings.from_env(enabled)
    assert configured.mcp_enabled is False

    enabled["MCP_ENABLED"] = "on"
    configured = Settings.from_env(enabled)
    assert configured.mcp_enabled is True
    assert configured.mcp_loopback_only is False
    assert configured.mcp_token == TOKEN
    assert TOKEN not in repr(configured)

    disabled_port = dict(enabled)
    disabled_port["MCP_PORT"] = "0"
    assert Settings.from_env(disabled_port).mcp_enabled is False

    conflict = dict(enabled)
    conflict["PUSH_PORT"] = "8766"
    with pytest.raises(ValueError, match="MCP_PORT"):
        Settings.from_env(conflict)

    for name, value in (
        ("MCP_MAX_BODY_BYTES", "10"),
        ("MCP_MAX_TEXT_CHARS", "0"),
        ("MCP_MAX_CONCURRENCY", "65"),
        ("MCP_RATE_LIMIT_PER_MINUTE", "0"),
        ("MCP_REQUEST_TIMEOUT_S", "0.1"),
        ("MCP_MAX_RECORDS", "0"),
        ("MCP_MAX_DELIVERY_ATTEMPTS", "0"),
        ("MCP_BATCH_MAX_MESSAGES", "0"),
        ("MCP_BATCH_MAX_CHARS", "7999"),
    ):
        invalid = dict(enabled)
        invalid[name] = value
        with pytest.raises(ValueError):
            Settings.from_env(invalid)

    invalid_token = dict(env)
    invalid_token["MCP_TOKEN"] = "bad token"
    with pytest.raises(ValueError, match="MCP_TOKEN"):
        Settings.from_env(invalid_token)
    invalid_host = dict(enabled)
    invalid_host["MCP_HOST"] = "bad host"
    with pytest.raises(ValueError, match="MCP_HOST"):
        Settings.from_env(invalid_host)


@pytest.mark.parametrize("value", ["on", "ON", " true ", "1"])
def test_mcp_enabled_switch_accepts_explicit_enable_values(
    tmp_path: Path,
    value: str,
) -> None:
    settings = Settings.from_env(
        {
            "BRIDGE_STATE_DIR": str(tmp_path),
            "MUSE_SESSION_ID": DEFAULT_SESSION,
            "MCP_TOKEN": TOKEN,
            "MCP_ENABLED": value,
        }
    )
    assert settings.mcp_switch_enabled is True
    assert settings.mcp_switch_invalid is False
    assert settings.mcp_enabled is True


@pytest.mark.parametrize("value", ["off", "OFF", " false ", "0"])
def test_mcp_enabled_switch_accepts_explicit_disable_values(
    tmp_path: Path,
    value: str,
) -> None:
    settings = Settings.from_env(
        {
            "BRIDGE_STATE_DIR": str(tmp_path),
            "MUSE_SESSION_ID": DEFAULT_SESSION,
            "MCP_TOKEN": TOKEN,
            "MCP_ENABLED": value,
        }
    )
    assert settings.mcp_switch_enabled is False
    assert settings.mcp_switch_invalid is False
    assert settings.mcp_enabled is False


@pytest.mark.parametrize("value", ["", "yes", "enabled", "2"])
def test_mcp_enabled_switch_treats_unknown_values_as_disabled(
    tmp_path: Path,
    value: str,
) -> None:
    settings = Settings.from_env(
        {
            "BRIDGE_STATE_DIR": str(tmp_path),
            "MUSE_SESSION_ID": DEFAULT_SESSION,
            "MCP_TOKEN": TOKEN,
            "MCP_ENABLED": value,
        }
    )
    assert settings.mcp_switch_enabled is False
    assert settings.mcp_switch_invalid is True
    assert settings.mcp_enabled is False


@pytest.mark.asyncio
async def test_mcp_auth_protocol_and_three_step_tools_flow(tmp_path: Path) -> None:
    muse = FakeMuse()
    async with running_mcp(tmp_path, muse) as (_, server):
        async with httpx.AsyncClient(
            base_url=f"http://127.0.0.1:{server.port}",
            trust_env=False,
            timeout=5.0,
        ) as client:
            missing = await _rpc(client, {"jsonrpc": "2.0", "id": 1, "method": "ping"}, token=None)
            assert missing.status_code == 401
            assert missing.headers["www-authenticate"] == "Bearer"
            assert TOKEN not in missing.text
            wrong = await _rpc(
                client,
                {"jsonrpc": "2.0", "id": 1, "method": "ping"},
                token="wrong-token",
            )
            assert wrong.status_code == 401

            initialized = await _rpc(
                client,
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {
                        "protocolVersion": "2025-11-25",
                        "capabilities": {},
                        "clientInfo": {"name": "pytest", "version": "1"},
                    },
                },
            )
            assert initialized.status_code == 200
            result = initialized.json()["result"]
            assert result["protocolVersion"] == "2025-11-25"
            assert result["capabilities"]["tools"] == {"listChanged": False}
            assert result["serverInfo"]["name"] == "wechat-muse-bridge"

            notification = await _rpc(
                client,
                {
                    "jsonrpc": "2.0",
                    "method": "notifications/initialized",
                },
            )
            assert notification.status_code == 202
            assert notification.content == b""

            listed = await _rpc(
                client,
                {"jsonrpc": "2.0", "id": 2, "method": "tools/list"},
            )
            assert listed.status_code == 200
            tools = listed.json()["result"]["tools"]
            assert [tool["name"] for tool in tools] == [
                "send_message",
                "set_batch_window",
                "flush_batch",
                "health",
            ]
            send_tool = next(
                tool for tool in tools if tool["name"] == "send_message"
            )
            assert (
                "Omit to use"
                in send_tool["inputSchema"]["properties"][
                    "batch_quiet_seconds"
                ]["description"]
            )
            window_tool = next(
                tool for tool in tools if tool["name"] == "set_batch_window"
            )
            assert window_tool["inputSchema"]["required"] == ["quiet_seconds"]

            first = await _tool_call(
                client,
                "send_message",
                {
                    "text": "first direct message",
                    "idempotency_key": "fixture-key-1",
                },
            )
            assert first["isError"] is False
            first_data = first["structuredContent"]
            assert first_data["status"] == "delivered"
            assert first_data["delivered"] is True
            assert first_data["channel"] == "gadget"
            assert first_data["session_id"] == DEFAULT_SESSION
            assert first_data["message_id"] == "ack-1"

            duplicate = await _tool_call(
                client,
                "send_message",
                {
                    "text": "first direct message",
                    "idempotency_key": "fixture-key-1",
                },
            )
            assert duplicate["structuredContent"] == first_data

            conflict = await _tool_call(
                client,
                "send_message",
                {
                    "text": "different direct message",
                    "idempotency_key": "fixture-key-1",
                },
            )
            assert conflict["isError"] is True
            assert (
                conflict["structuredContent"]["error"]["code"]
                == "idempotency_conflict"
            )

            other = await _tool_call(
                client,
                "send_message",
                {
                    "text": "message for another session",
                    "session_id": OTHER_SESSION,
                    "idempotency_key": "fixture-key-2",
                },
            )
            assert other["structuredContent"]["session_id"] == OTHER_SESSION
            assert other["structuredContent"]["status"] == "delivered"
            assert [call["session_id"] for call in muse.calls] == [
                DEFAULT_SESSION,
                OTHER_SESSION,
            ]


@pytest.mark.asyncio
async def test_mcp_health_is_sanitized_and_default_session_enables_forwarding(
    tmp_path: Path,
) -> None:
    muse = FakeMuse()
    forwarded = 0

    def enable_forwarding() -> None:
        nonlocal forwarded
        forwarded += 1

    delivery = _delivery_service(
        tmp_path,
        muse,
        on_default_session_send=enable_forwarding,
    )
    secret_vm = "vm-must-not-leak"
    secret_value = "credential-must-not-leak"

    def health_handler() -> Dict[str, Any]:
        return {
            "ok": True,
            "muse_connected": True,
            "muse_backend": "dual",
            "muse_chat_channel": "gadget",
            "muse_vm_id": secret_vm,
            "muse_token": secret_value,
            "session_content": secret_value,
        }

    async with running_mcp(
        tmp_path,
        muse,
        delivery=delivery,
        health_handler=health_handler,
    ) as (_, server):
        async with httpx.AsyncClient(
            base_url=f"http://127.0.0.1:{server.port}",
            trust_env=False,
            timeout=5.0,
        ) as client:
            sent = await _tool_call(
                client,
                "send_message",
                {
                    "text": "default session message",
                    "idempotency_key": "default-key",
                },
            )
            assert sent["structuredContent"]["status"] == "delivered"
            assert forwarded == 1

            health = await _tool_call(client, "health")
            assert health["isError"] is False
            data = health["structuredContent"]
            assert data["muse_connected"] is True
            assert data["mcp_enabled"] is True
            assert data["mcp_server_enabled"] is True
            assert data["mcp_server_status"] == "running"
            assert "mcp_delivery_delivered" in data
            assert secret_vm not in health["content"][0]["text"]
            assert secret_value not in health["content"][0]["text"]
            assert DEFAULT_SESSION not in health["content"][0]["text"]


@pytest.mark.asyncio
async def test_mcp_offline_queue_recovers_once_and_restart_is_idempotent(
    tmp_path: Path,
) -> None:
    muse = FakeMuse(connected=False)
    delivery = _delivery_service(tmp_path, muse, offline_retry_s=0.02)
    async with running_mcp(
        tmp_path,
        muse,
        delivery=delivery,
    ) as (service, server):
        async with httpx.AsyncClient(
            base_url=f"http://127.0.0.1:{server.port}",
            trust_env=False,
            timeout=5.0,
        ) as client:
            queued = await _tool_call(
                client,
                "send_message",
                {
                    "text": "queued while both channels are down",
                    "idempotency_key": "offline-key",
                },
            )
            assert queued["isError"] is False
            assert queued["structuredContent"]["status"] == "queued"
            assert muse.calls == []
            duplicate = await _tool_call(
                client,
                "send_message",
                {
                    "text": "queued while both channels are down",
                    "idempotency_key": "offline-key",
                },
            )
            assert duplicate["structuredContent"]["delivery_id"] == queued["structuredContent"]["delivery_id"]
            assert muse.calls == []

            muse.connected = True
            await _wait_for(
                lambda: service.stats()["mcp_delivery_delivered"] == 1
            )
            assert len(muse.calls) == 1

            delivered = await _tool_call(
                client,
                "send_message",
                {
                    "text": "queued while both channels are down",
                    "idempotency_key": "offline-key",
                },
            )
            assert delivered["structuredContent"]["status"] == "delivered"
            assert len(muse.calls) == 1
    await delivery.stop()

    restarted_muse = FakeMuse(connected=True)
    restarted = _delivery_service(
        tmp_path,
        restarted_muse,
        offline_retry_s=0.02,
    )
    await restarted.start()
    try:
        result = await restarted.submit(
            text="queued while both channels are down",
            session_id=DEFAULT_SESSION,
            idempotency_key="offline-key",
        )
        assert result["status"] == "delivered"
        assert restarted_muse.calls == []
    finally:
        await restarted.stop()


@pytest.mark.asyncio
async def test_mcp_ack_uncertain_is_ambiguous_and_never_retried(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    muse = FakeMuse()
    muse.errors.append(MuseSendUncertain("fixture uncertain outcome"))
    delivery = _delivery_service(tmp_path, muse)
    caplog.set_level(
        logging.INFO,
        logger="wechat_muse_bridge.mcp_delivery",
    )
    async with running_mcp(
        tmp_path,
        muse,
        delivery=delivery,
    ) as (service, server):
        async with httpx.AsyncClient(
            base_url=f"http://127.0.0.1:{server.port}",
            trust_env=False,
            timeout=5.0,
        ) as client:
            first = await _tool_call(
                client,
                "send_message",
                {
                    "text": "uncertain message body",
                    "idempotency_key": "uncertain-key",
                },
            )
            assert first["isError"] is False
            assert first["structuredContent"]["status"] == "ambiguous"
            second = await _tool_call(
                client,
                "send_message",
                {
                    "text": "uncertain message body",
                    "idempotency_key": "uncertain-key",
                },
            )
            assert second["structuredContent"]["status"] == "ambiguous"
            assert len(muse.calls) == 1
            assert service.stats()["mcp_delivery_ambiguous"] == 1
        assert "uncertain message body" not in caplog.text

    files = list((tmp_path / "mcp" / "deliveries").glob("*.json"))
    assert len(files) == 1
    stored = read_json(files[0], {})
    assert stored["state"] == "ambiguous"
    assert "text" not in stored
    restarted_muse = FakeMuse()
    restarted = _delivery_service(tmp_path, restarted_muse)
    await restarted.start()
    try:
        repeated = await restarted.submit(
            text="uncertain message body",
            session_id=DEFAULT_SESSION,
            idempotency_key="uncertain-key",
        )
        assert repeated["status"] == "ambiguous"
        assert restarted_muse.calls == []
    finally:
        await restarted.stop()


@pytest.mark.asyncio
async def test_mcp_interrupted_sending_recovers_ambiguous_not_resend(
    tmp_path: Path,
) -> None:
    muse = FakeMuse(connected=False)
    delivery = _delivery_service(tmp_path, muse, offline_retry_s=0.05)
    await delivery.start()
    try:
        queued = await delivery.submit(
            text="persisted before simulated crash",
            session_id=DEFAULT_SESSION,
            idempotency_key="crash-key",
        )
        assert queued["status"] == "queued"
    finally:
        await delivery.stop()
    path = next((tmp_path / "mcp" / "deliveries").glob("*.json"))
    record = read_json(path, {})
    record["state"] = "sending"
    record["attempts"] = 1
    record["last_attempt_at"] = time.time()
    atomic_write_json(path, record)

    restarted_muse = FakeMuse(connected=True)
    restarted = _delivery_service(tmp_path, restarted_muse)
    await restarted.start()
    try:
        result = await restarted.submit(
            text="persisted before simulated crash",
            session_id=DEFAULT_SESSION,
            idempotency_key="crash-key",
        )
        assert result["status"] == "ambiguous"
        assert restarted.stats()["mcp_delivery_ambiguous"] == 1
        assert restarted_muse.calls == []
        recovered = read_json(path, {})
        assert recovered["state"] == "ambiguous"
        assert recovered["last_error"] == "process_interrupted_while_sending"
        assert "text" not in recovered
    finally:
        await restarted.stop()


@pytest.mark.asyncio
async def test_mcp_timeout_does_not_cancel_or_duplicate_inflight_send(
    tmp_path: Path,
) -> None:
    muse = FakeMuse()
    muse.block = asyncio.Event()
    delivery = _delivery_service(
        tmp_path,
        muse,
        request_timeout_s=0.12,
    )
    await delivery.start()
    try:
        first = await delivery.submit(
            text="slow acknowledgement message",
            session_id=DEFAULT_SESSION,
            idempotency_key="slow-key",
        )
        assert first["status"] == "queued"
        assert len(muse.calls) == 1
        muse.block.set()
        await _wait_for(
            lambda: delivery.stats()["mcp_delivery_delivered"] == 1
        )
        repeated = await delivery.submit(
            text="slow acknowledgement message",
            session_id=DEFAULT_SESSION,
            idempotency_key="slow-key",
        )
        assert repeated["status"] == "delivered"
        assert len(muse.calls) == 1
    finally:
        await delivery.stop()


@pytest.mark.asyncio
async def test_mcp_channel_rejection_requeues_until_recovery(
    tmp_path: Path,
) -> None:
    muse = FakeMuse()
    muse.errors.extend(
        [
            MuseSendRejected(502),
            MuseSendRejected(502),
        ]
    )
    delivery = _delivery_service(
        tmp_path,
        muse,
        request_timeout_s=0.08,
    )
    await delivery.start()
    try:
        first = await delivery.submit(
            text="retry after channel recovery",
            session_id=DEFAULT_SESSION,
            idempotency_key="retry-key",
        )
        assert first["status"] == "queued"
        await _wait_for(
            lambda: delivery.stats()["mcp_delivery_delivered"] == 1
        )
        assert len(muse.calls) == 3
        repeated = await delivery.submit(
            text="retry after channel recovery",
            session_id=DEFAULT_SESSION,
            idempotency_key="retry-key",
        )
        assert repeated["status"] == "delivered"
        assert len(muse.calls) == 3
    finally:
        await delivery.stop()


@pytest.mark.asyncio
async def test_mcp_uses_real_dual_fallback_when_gadget_returns_502(
    tmp_path: Path,
) -> None:
    primary = DualEndpoint("gadget")
    fallback = DualEndpoint("web")
    primary.errors.append(MuseSendRejected(502))
    dual = DualMuseClient(primary, fallback)
    delivery = _delivery_service(tmp_path, dual)
    async with running_mcp(
        tmp_path,
        dual,
        delivery=delivery,
        health_handler=lambda: {"ok": True},
    ) as (_, server):
        async with httpx.AsyncClient(
            base_url=f"http://127.0.0.1:{server.port}",
            trust_env=False,
            timeout=5.0,
        ) as client:
            result = await _tool_call(
                client,
                "send_message",
                {
                    "text": "fallback to cookie channel",
                    "session_id": OTHER_SESSION,
                    "idempotency_key": "dual-fallback-key",
                },
            )
    assert result["structuredContent"]["status"] == "delivered"
    assert result["structuredContent"]["channel"] == "web"
    assert result["structuredContent"]["session_id"] == OTHER_SESSION
    assert len(primary.sent) == 1
    assert len(fallback.sent) == 1
    assert fallback.sent[0]["session_id"] == OTHER_SESSION
    await dual.close()


@pytest.mark.asyncio
async def test_mcp_batch_tools_merge_flush_and_report_health(
    tmp_path: Path,
) -> None:
    muse = FakeMuse()
    async with running_mcp(tmp_path, muse) as (_, server):
        async with httpx.AsyncClient(
            base_url=f"http://127.0.0.1:{server.port}",
            trust_env=False,
            timeout=5.0,
        ) as client:
            first = await _tool_call(
                client,
                "send_message",
                {
                    "text": "first batched line",
                    "idempotency_key": "batch-message-1",
                    "batch_quiet_seconds": 180,
                },
            )
            assert first["isError"] is False
            first_data = first["structuredContent"]
            assert first_data["status"] == "batched"
            assert first_data["message_count"] == 1
            assert first_data["batch_key"] == ""
            assert (
                first_data["max_wait_deadline"]
                - first_data["quiet_deadline"]
                == 360
            )
            assert muse.calls == []

            duplicate = await _tool_call(
                client,
                "send_message",
                {
                    "text": "first batched line",
                    "idempotency_key": "batch-message-1",
                    "batch_quiet_seconds": 180,
                },
            )
            assert duplicate["structuredContent"]["batch_id"] == first_data["batch_id"]
            assert duplicate["structuredContent"]["message_count"] == 1
            conflict = await _tool_call(
                client,
                "send_message",
                {
                    "text": "different batched line",
                    "idempotency_key": "batch-message-1",
                    "batch_quiet_seconds": 180,
                },
            )
            assert conflict["isError"] is True
            assert (
                conflict["structuredContent"]["error"]["code"]
                == "idempotency_conflict"
            )

            second = await _tool_call(
                client,
                "send_message",
                {
                    "text": "second batched line",
                    "idempotency_key": "batch-message-2",
                    "batch_quiet_seconds": 180,
                    "batch_key": "",
                },
            )
            assert second["structuredContent"]["batch_id"] == first_data["batch_id"]
            assert second["structuredContent"]["message_count"] == 2

            health = await _tool_call(client, "health")
            health_data = health["structuredContent"]
            assert health_data["mcp_batches_pending"] == 1
            assert isinstance(
                health_data["mcp_batches_next_flush_at"],
                (int, float),
            )

            flushed = await _tool_call(
                client,
                "flush_batch",
                {"batch_key": ""},
            )
            assert flushed["isError"] is False
            flushed_data = flushed["structuredContent"]
            assert flushed_data["status"] == "delivered"
            assert flushed_data["flushed"] is True
            assert flushed_data["batch_id"] == first_data["batch_id"]
            assert flushed_data["message_count"] == 2
            assert [call["text"] for call in muse.calls] == [
                "first batched line\n\nsecond batched line"
            ]

            empty = await _tool_call(
                client,
                "flush_batch",
                {"batch_key": ""},
            )
            assert empty["isError"] is False
            assert empty["structuredContent"]["status"] == "empty"
            assert empty["structuredContent"]["flushed"] is False

            after_flush = await _tool_call(
                client,
                "send_message",
                {
                    "text": "first batched line",
                    "idempotency_key": "batch-message-1",
                    "batch_quiet_seconds": 180,
                },
            )
            assert after_flush["structuredContent"]["batch_id"] == first_data["batch_id"]
            assert after_flush["structuredContent"]["batch_state"] == "closed"
            assert len(muse.calls) == 1


@pytest.mark.asyncio
async def test_mcp_batch_parameter_validation_does_not_enqueue(
    tmp_path: Path,
) -> None:
    muse = FakeMuse()
    async with running_mcp(tmp_path, muse) as (_, server):
        async with httpx.AsyncClient(
            base_url=f"http://127.0.0.1:{server.port}",
            trust_env=False,
            timeout=5.0,
        ) as client:
            invalid_cases = (
                {"text": "a", "batch_quiet_seconds": 0.5},
                {"text": "a", "batch_quiet_seconds": 1, "batch_max_wait_seconds": 0},
                {"text": "a", "batch_quiet_seconds": 3601},
                {"text": "a", "batch_quiet_seconds": 1, "batch_key": "x" * 201},
            )
            for arguments in invalid_cases:
                result = await _tool_call(
                    client,
                    "send_message",
                    arguments,
                )
                assert result["isError"] is True
                assert (
                    result["structuredContent"]["error"]["code"]
                    == "invalid_arguments"
                )
            invalid_flush = await _tool_call(
                client,
                "flush_batch",
                {"session_id": "not-a-uuid"},
            )
            assert invalid_flush["isError"] is True
            assert (
                invalid_flush["structuredContent"]["error"]["code"]
                == "invalid_session_id"
            )
            for arguments in (
                {},
                {"quiet_seconds": 0.5},
                {"quiet_seconds": 3601},
                {"quiet_seconds": 10, "session_id": "not-a-uuid"},
            ):
                invalid_window = await _tool_call(
                    client,
                    "set_batch_window",
                    arguments,
                )
                assert invalid_window["isError"] is True
            assert muse.calls == []
            health = await _tool_call(client, "health")
            assert health["structuredContent"]["mcp_batches_pending"] == 0


@pytest.mark.asyncio
async def test_mcp_set_batch_window_persists_and_zero_merges_current(
    tmp_path: Path,
) -> None:
    muse = FakeMuse()
    async with running_mcp(tmp_path, muse) as (_, server):
        async with httpx.AsyncClient(
            base_url=f"http://127.0.0.1:{server.port}",
            trust_env=False,
            timeout=5.0,
        ) as client:
            first = await _tool_call(
                client,
                "send_message",
                {
                    "text": "first",
                    "idempotency_key": "window-1",
                    "batch_quiet_seconds": 180,
                },
            )
            assert first["structuredContent"]["status"] == "batched"

            second = await _tool_call(
                client,
                "send_message",
                {
                    "text": "second uses persisted window",
                    "idempotency_key": "window-2",
                },
            )
            assert second["structuredContent"]["status"] == "batched"
            assert second["structuredContent"]["message_count"] == 2
            assert second["structuredContent"]["quiet_seconds"] == 180

            reset = await _tool_call(
                client,
                "set_batch_window",
                {"quiet_seconds": 0},
            )
            assert reset["structuredContent"]["status"] == "delivered"
            assert reset["structuredContent"]["quiet_seconds"] == 0
            assert reset["structuredContent"]["message_count"] == 2
            assert muse.calls == [
                {
                    "session_id": DEFAULT_SESSION,
                    "text": "first\n\nsecond uses persisted window",
                }
            ]

            immediate = await _tool_call(
                client,
                "send_message",
                {
                    "text": "after reset",
                    "idempotency_key": "window-3",
                },
            )
            assert immediate["structuredContent"]["status"] == "delivered"
            assert len(muse.calls) == 2

            configured = await _tool_call(
                client,
                "set_batch_window",
                {"quiet_seconds": 90, "batch_key": "later"},
            )
            assert configured["structuredContent"]["status"] == "configured"
            assert configured["structuredContent"]["quiet_seconds"] == 90
            assert configured["structuredContent"]["message_count"] == 0

            next_batch = await _tool_call(
                client,
                "send_message",
                {
                    "text": "later group first",
                    "idempotency_key": "later-1",
                    "batch_key": "later",
                },
            )
            assert next_batch["structuredContent"]["status"] == "batched"
            assert next_batch["structuredContent"]["quiet_seconds"] == 90

            merged_current = await _tool_call(
                client,
                "send_message",
                {
                    "text": "later group current",
                    "idempotency_key": "later-2",
                    "batch_key": "later",
                    "batch_quiet_seconds": 0,
                },
            )
            assert merged_current["structuredContent"]["status"] == "delivered"
            assert merged_current["structuredContent"]["message_count"] == 2
            assert muse.calls[-1]["text"] == (
                "later group first\n\nlater group current"
            )


@pytest.mark.asyncio
async def test_mcp_flush_batch_accepts_explicit_session_and_key(
    tmp_path: Path,
) -> None:
    muse = FakeMuse()
    async with running_mcp(tmp_path, muse) as (_, server):
        async with httpx.AsyncClient(
            base_url=f"http://127.0.0.1:{server.port}",
            trust_env=False,
            timeout=5.0,
        ) as client:
            queued = await _tool_call(
                client,
                "send_message",
                {
                    "text": "explicit group message",
                    "session_id": OTHER_SESSION,
                    "idempotency_key": "explicit-group-key",
                    "batch_quiet_seconds": 180,
                    "batch_key": "separate",
                },
            )
            assert queued["structuredContent"]["status"] == "batched"
            flushed = await _tool_call(
                client,
                "flush_batch",
                {
                    "session_id": OTHER_SESSION,
                    "batch_key": "separate",
                },
            )
            assert flushed["structuredContent"]["status"] == "delivered"
            assert flushed["structuredContent"]["session_id"] == OTHER_SESSION
            assert muse.calls[0]["session_id"] == OTHER_SESSION
            assert muse.calls[0]["text"] == "explicit group message"


@pytest.mark.asyncio
async def test_mcp_rejects_invalid_session_body_and_text(
    tmp_path: Path,
) -> None:
    muse = FakeMuse()
    async with running_mcp(
        tmp_path,
        muse,
        max_body_bytes=2048,
        max_text_chars=10,
    ) as (_, server):
        async with httpx.AsyncClient(
            base_url=f"http://127.0.0.1:{server.port}",
            trust_env=False,
            timeout=5.0,
        ) as client:
            too_large = await client.post(
                "/mcp",
                content=b"{" + (b"x" * 3000),
                headers=_headers(),
            )
            assert too_large.status_code == 413
            assert too_large.json()["error"] == "request_body_too_large"

            invalid_session = await _tool_call(
                client,
                "send_message",
                {"text": "short", "session_id": "not-a-uuid"},
            )
            assert invalid_session["isError"] is True
            assert (
                invalid_session["structuredContent"]["error"]["code"]
                == "invalid_session_id"
            )
            too_long = await _tool_call(
                client,
                "send_message",
                {"text": "12345678901"},
            )
            assert too_long["isError"] is True
            assert (
                too_long["structuredContent"]["error"]["code"]
                == "text_too_long"
            )
            assert muse.calls == []


@pytest.mark.asyncio
async def test_mcp_rate_limit_and_concurrency_are_bounded(
    tmp_path: Path,
) -> None:
    muse = FakeMuse()
    async with running_mcp(
        tmp_path,
        muse,
        rate_limit_per_minute=2,
        max_concurrency=8,
    ) as (_, server):
        async with httpx.AsyncClient(
            base_url=f"http://127.0.0.1:{server.port}",
            trust_env=False,
            timeout=5.0,
        ) as client:
            for request_id in (1, 2):
                response = await _rpc(
                    client,
                    {"jsonrpc": "2.0", "id": request_id, "method": "ping"},
                )
                assert response.status_code == 200
            limited = await _rpc(
                client,
                {"jsonrpc": "2.0", "id": 3, "method": "ping"},
            )
            assert limited.status_code == 429
            assert limited.json()["error"] == "rate_limited"

    blocked_muse = FakeMuse()
    blocked_muse.block = asyncio.Event()
    async with running_mcp(
        tmp_path / "concurrency",
        blocked_muse,
        rate_limit_per_minute=10,
        max_concurrency=1,
        request_timeout_s=2.0,
    ) as (_, server):
        async with httpx.AsyncClient(
            base_url=f"http://127.0.0.1:{server.port}",
            trust_env=False,
            timeout=5.0,
        ) as client:
            first = asyncio.create_task(
                _tool_call(
                    client,
                    "send_message",
                    {
                        "text": "holds the only MCP slot",
                        "idempotency_key": "concurrency-key",
                    },
                )
            )
            await _wait_for(lambda: blocked_muse.started)
            second = await _rpc(
                client,
                {"jsonrpc": "2.0", "id": 2, "method": "ping"},
            )
            assert second.status_code == 429
            assert (
                second.json()["error"]
                == "too_many_concurrent_requests"
            )
            blocked_muse.block.set()
            result = await first
            assert result["structuredContent"]["status"] == "delivered"


@pytest.mark.asyncio
async def test_mcp_audit_logs_omit_token_text_and_full_session(
    tmp_path: Path,
) -> None:
    muse = FakeMuse()
    secret_text = "plaintext-message-must-not-be-logged"
    messages: List[str] = []

    class Handler(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            messages.append(record.getMessage())

    logger = logging.getLogger("wechat_muse_bridge.mcp_server")
    handler = Handler(level=logging.INFO)
    previous_level = logger.level
    logger.setLevel(logging.INFO)
    logger.addHandler(handler)
    try:
        async with running_mcp(tmp_path, muse) as (_, server):
            async with httpx.AsyncClient(
                base_url=f"http://127.0.0.1:{server.port}",
                trust_env=False,
                timeout=5.0,
            ) as client:
                result = await _tool_call(
                    client,
                    "send_message",
                    {
                        "text": secret_text,
                        "session_id": OTHER_SESSION,
                        "idempotency_key": "log-key",
                    },
                )
                assert result["structuredContent"]["status"] == "delivered"
    finally:
        logger.removeHandler(handler)
        logger.setLevel(previous_level)
    output = "\n".join(messages)
    assert "MCP tool call" in output
    assert "send_message" in output
    assert OTHER_SESSION[-6:] in output
    assert OTHER_SESSION not in output
    assert secret_text not in output
    assert TOKEN not in output


@pytest.mark.asyncio
async def test_mcp_server_refuses_to_start_without_token(tmp_path: Path) -> None:
    muse = FakeMuse()
    delivery = _delivery_service(tmp_path, muse)
    batches = _batch_service(tmp_path, delivery)
    with pytest.raises(ValueError, match="MCP_TOKEN"):
        McpServer(
            host="127.0.0.1",
            port=0,
            token="",
            batches=batches,
            health_handler=lambda: {},
            default_session_id=DEFAULT_SESSION,
            max_body_bytes=1024,
            max_text_chars=100,
            max_concurrency=1,
            rate_limit_per_minute=1,
            request_timeout_s=1.0,
        )
