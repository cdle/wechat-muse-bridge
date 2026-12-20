from __future__ import annotations

import asyncio
import contextlib
import logging
from pathlib import Path
from typing import Any, AsyncIterator, Dict, List, Optional, Sequence
from urllib.parse import urlsplit

import pytest

from wechat_muse_bridge.bridge import (
    BridgeCoordinator,
    MediaFetcher,
    MuseReplyRouter,
    TypingManager,
)
from wechat_muse_bridge.config import Settings
from wechat_muse_bridge.device_tools import DeviceToolExecutor
from wechat_muse_bridge.dual_client import (
    DEFAULT_GADGET_FAILURE_GRACE_S,
    DEFAULT_GADGET_RECOVERY_STABLE_S,
    DualMuseClient,
)
from wechat_muse_bridge.media import ConvertedMessage
from wechat_muse_bridge.muse_client import (
    GadgetMuseBackend,
    MuseAck,
    MuseImage,
    MuseSendRejected,
    MuseSendUncertain,
    MuseTunnelMedia,
    MuseTunnelMediaError,
    MuseUnavailable,
)
from wechat_muse_bridge.muse_web import WebMediaFallback, WebMuseBackend
from wechat_muse_bridge.runtime import make_muse_client
from wechat_muse_bridge.storage import (
    ContextStore,
    DurableInbox,
    JsonRecordStore,
)
from wechat_muse_bridge.text import FilePolicy, WidgetRegistry


class _LogHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__(level=logging.INFO)
        self.messages: List[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.messages.append(record.getMessage())


@contextlib.contextmanager
def capture_logs():
    logger = logging.getLogger("wechat_muse_bridge.dual_client")
    handler = _LogHandler()
    previous_level = logger.level
    logger.setLevel(logging.INFO)
    logger.addHandler(handler)
    try:
        yield handler.messages
    finally:
        logger.removeHandler(handler)
        logger.setLevel(previous_level)


class FakeEndpoint:
    def __init__(
        self,
        name: str,
        *,
        connected: bool = False,
        vm_id: str = "vm-fixture",
    ) -> None:
        self.name = name
        self.backend_name = name
        self.session_id = "session-fixed"
        self.connected = connected
        self.status = "connected" if connected else "disconnected"
        self.last_error: Optional[str] = None
        self.vm_id = vm_id
        self.vm_id_current = vm_id
        self.vm_name_current = vm_id
        self.device_id_current = "gadget-fixture" if name == "gadget" else None
        self.connected_at = 1.0 if connected else None
        self.reconnect_count = 0
        self.sent: List[Any] = []
        self.send_errors: List[BaseException] = []
        self.download_calls: List[Dict[str, Any]] = []
        self.download_errors: List[BaseException] = []
        self.download_payload = f"{name}-media".encode()
        self.health_data: Dict[str, Any] = {
            "muse_backend": name,
            "muse_backend_degraded": False,
            "muse_auth_state": "ok",
        }
        self.closed = False
        self.stopped = False
        self._events: "asyncio.Queue[Optional[Dict[str, Any]]]" = asyncio.Queue()

    def set_connected(self, connected: bool) -> None:
        self.connected = connected
        self.status = "connected" if connected else "disconnected"
        self.connected_at = 2.0 if connected else None

    def push_event(self, event: Dict[str, Any]) -> None:
        self._events.put_nowait(event)

    def fail_next_send(self, error: BaseException) -> None:
        self.send_errors.append(error)

    def fail_next_download(self, error: BaseException) -> None:
        self.download_errors.append(error)

    async def events(self) -> AsyncIterator[Dict[str, Any]]:
        while True:
            event = await self._events.get()
            if event is None:
                return
            yield event

    async def send_message(
        self,
        text: str,
        images: Sequence[MuseImage] = (),
        *,
        session_id: Optional[str] = None,
    ) -> MuseAck:
        self.sent.append((text, tuple(images), session_id))
        if self.send_errors:
            raise self.send_errors.pop(0)
        return MuseAck(
            message_id=f"ack-{self.name}-{len(self.sent)}",
            session_id=session_id or self.session_id,
            raw={"channel": self.name},
        )

    async def wait_connected(self, timeout: Optional[float] = None) -> None:
        async def wait_loop() -> None:
            while not self.connected:
                await asyncio.sleep(0.005)

        if timeout is None:
            await wait_loop()
        else:
            await asyncio.wait_for(wait_loop(), timeout=timeout)

    async def download_tunnel_media(
        self,
        url: str,
        *,
        destination_dir: Path,
        max_bytes: int,
        timeout_s: float = 60.0,
    ) -> MuseTunnelMedia:
        self.download_calls.append(
            {
                "url": url,
                "destination_dir": destination_dir,
                "max_bytes": max_bytes,
                "timeout_s": timeout_s,
            }
        )
        if self.download_errors:
            raise self.download_errors.pop(0)
        destination_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        destination = destination_dir / f"{self.name}-media.bin"
        destination.write_bytes(self.download_payload)
        return MuseTunnelMedia(
            path=destination,
            mime_type="image/png",
            size=len(self.download_payload),
            host=urlsplit(url).hostname or "",
            via=self.name,
        )

    def health(self) -> Dict[str, Any]:
        return dict(self.health_data)

    def stop(self) -> None:
        self.stopped = True

    async def close(self) -> None:
        self.closed = True


@pytest.mark.asyncio
async def test_dual_send_prefers_gadget_then_falls_back_once_when_disconnected() -> None:
    primary = FakeEndpoint("gadget", connected=True)
    fallback = FakeEndpoint("web", connected=True)
    dual = DualMuseClient(primary, fallback)

    first = await dual.send_message("ordinary inbound")
    assert first.message_id == "ack-gadget-1"
    assert len(primary.sent) == 1
    assert fallback.sent == []

    primary.set_connected(False)
    image = MuseImage(b"jpeg-data", "image/jpeg", "photo.jpg")
    with capture_logs() as logs:
        second = await dual.send_message("fallback inbound", [image])
    assert second.message_id == "ack-web-1"
    assert len(primary.sent) == 1
    assert len(fallback.sent) == 1
    assert fallback.sent[0][1] == (image,)
    assert fallback.sent[0][2] == "session-fixed"
    assert any(
        "Muse chat send result" in message
        and "channel=web" in message
        and "result=ok" in message
        and "purpose=chat" in message
        for message in logs
    )
    assert any(
        "Muse dual chat channel switched" in message
        and "from=gadget, to=web" in message
        and "purpose=chat" in message
        for message in logs
    )
    assert dual.active_channel == "web"
    assert all("fallback inbound" not in message for message in logs)
    assert dual.connected is True
    await dual.close()


@pytest.mark.asyncio
async def test_dual_explicit_target_session_uses_fallback_and_reports_actual_channel() -> None:
    primary = FakeEndpoint("gadget", connected=True)
    fallback = FakeEndpoint("web", connected=True)
    dual = DualMuseClient(primary, fallback)
    target = "33333333-3333-4333-8333-333333333333"

    primary.fail_next_send(MuseSendRejected(502))
    ack = await dual.send_message_to_session(
        target,
        "direct MCP message",
    )

    assert ack.session_id == target
    assert ack.channel == "web"
    assert primary.sent[0][2] == target
    assert fallback.sent[0][2] == target
    assert len(fallback.sent) == 1
    await dual.close()


@pytest.mark.asyncio
async def test_dual_auth_failure_switches_to_web_for_chat() -> None:
    primary = FakeEndpoint("gadget", connected=False)
    primary.last_error = "MuseAuthError"
    fallback = FakeEndpoint("web", connected=True)
    dual = DualMuseClient(primary, fallback)

    with capture_logs() as logs:
        dual._update_channel_state(10.0)
        await dual.send_message("auth fallback")
    assert dual.active_channel == "web"
    assert dual.channel_reason == "gadget_auth_failure"
    assert len(primary.sent) == 0
    assert len(fallback.sent) == 1
    assert any(
        "from=gadget, to=web, reason=gadget_auth_failure" in message
        for message in logs
    )
    await dual.close()


@pytest.mark.asyncio
async def test_dual_channel_fails_over_immediately_and_recovers_with_hysteresis() -> None:
    primary = FakeEndpoint("gadget", connected=True)
    fallback = FakeEndpoint("web", connected=True)
    dual = DualMuseClient(primary, fallback)
    assert DEFAULT_GADGET_FAILURE_GRACE_S == 0.0
    assert DEFAULT_GADGET_RECOVERY_STABLE_S == 10.0

    dual._update_channel_state(0.0)
    assert dual.active_channel == "gadget"

    primary.set_connected(False)
    dual._update_channel_state(1.0)
    assert dual.active_channel == "web"
    assert dual.channel_reason == "gadget_unavailable"

    primary.set_connected(True)
    dual._update_channel_state(1.1)
    assert dual.active_channel == "web"
    dual._update_channel_state(10.9)
    assert dual.active_channel == "web"
    dual._update_channel_state(11.2)
    assert dual.active_channel == "gadget"
    assert dual.channel_reason == "gadget_recovered"
    await dual.close()


@pytest.mark.asyncio
async def test_dual_does_not_flap_back_when_cookie_drops_before_gadget_is_stable() -> None:
    primary = FakeEndpoint("gadget", connected=False)
    fallback = FakeEndpoint("web", connected=True)
    dual = DualMuseClient(primary, fallback)

    dual._update_channel_state(0.0)
    assert dual.active_channel == "web"

    primary.set_connected(True)
    fallback.set_connected(False)
    dual._update_channel_state(1.0)
    assert dual.active_channel == "web"
    dual._update_channel_state(5.0)
    assert dual.active_channel == "web"
    dual._update_channel_state(11.0)
    assert dual.active_channel == "gadget"
    assert dual.channel_reason == "web_unavailable"
    await dual.close()


@pytest.mark.asyncio
async def test_dual_keeps_primary_while_gadget_is_still_starting() -> None:
    primary = FakeEndpoint("gadget", connected=False)
    primary.status = "starting"
    fallback = FakeEndpoint("web", connected=True)
    dual = DualMuseClient(primary, fallback)

    dual._update_channel_state(1.0)
    assert dual.active_channel == "gadget"
    primary.status = "disconnected"
    dual._update_channel_state(1.1)
    assert dual.active_channel == "web"
    assert dual.channel_reason == "gadget_unavailable"
    await dual.close()


@pytest.mark.asyncio
async def test_dual_explicit_rejection_falls_back_but_uncertain_result_does_not() -> None:
    primary = FakeEndpoint("gadget", connected=True)
    fallback = FakeEndpoint("web", connected=True)
    dual = DualMuseClient(primary, fallback)

    primary.fail_next_send(MuseSendUncertain("ack lost"))
    with pytest.raises(MuseSendUncertain):
        await dual.send_message("do not duplicate")
    assert len(primary.sent) == 1
    assert fallback.sent == []

    primary.fail_next_send(MuseSendRejected(403))
    ack = await dual.send_message("known rejected")
    assert ack.message_id == "ack-web-1"
    assert len(primary.sent) == 2
    assert len(fallback.sent) == 1
    await dual.close()


def _make_router(tmp_path: Path) -> MuseReplyRouter:
    files_dir = tmp_path / "files"
    files_dir.mkdir(parents=True, exist_ok=True)
    outbound_dir = tmp_path / "media" / "outbound"
    outbound_dir.mkdir(parents=True, exist_ok=True)
    return MuseReplyRouter(
        session_id="session-fixed",
        owner_provider=lambda: "owner",
        widgets=WidgetRegistry(),
        outbound_seen=JsonRecordStore(tmp_path / "seen-out.json", max_items=100),
        selection_store=JsonRecordStore(tmp_path / "options.json", max_items=20),
        file_policy=FilePolicy([files_dir]),
        media_fetcher=MediaFetcher(),
        outbound_dir=outbound_dir,
        max_outbound_file_bytes=1024 * 1024,
        tunnel_files_dir=files_dir,
    )


@pytest.mark.asyncio
async def test_dual_both_channels_down_keeps_one_queue_item_until_recovery(
    tmp_path: Path,
) -> None:
    settings = Settings.from_env(
        {
            "BRIDGE_STATE_DIR": str(tmp_path / "state"),
            "MUSE_SESSION_ID": "session-fixed",
            "WECHAT_OWNER_IDS": "owner",
            "PUSH_PORT": "0",
        }
    )
    settings.ensure_directories()
    primary = FakeEndpoint("gadget", connected=False)
    fallback = FakeEndpoint("web", connected=False)
    dual = DualMuseClient(primary, fallback, state_poll_s=0.01)
    inbox = DurableInbox(settings.queue_dir)
    queued_message = {
        "message_id": "wechat-queued-once",
        "from_user_id": "owner",
        "item_list": [{"type": 1, "text_item": {"text": "queued once"}}],
    }
    assert inbox.enqueue(queued_message, "owner") == (True, "wechat-queued-once")
    assert inbox.enqueue(queued_message, "owner") == (False, "wechat-queued-once")
    assert inbox.counts()["pending"] == 1

    class Converter:
        async def convert(self, *args: Any, **kwargs: Any) -> ConvertedMessage:
            return ConvertedMessage(text="converted once", images=())

    router = _make_router(tmp_path)
    typing = TypingManager(
        ilink=object(),  # type: ignore[arg-type]
        interval_s=10.0,
        idle_timeout_s=600.0,
        session_id="session-fixed",
        seen_store=JsonRecordStore(tmp_path / "typing-seen.json", max_items=100),
    )
    coordinator = BridgeCoordinator(
        settings=settings,
        ilink=object(),  # type: ignore[arg-type]
        muse=dual,  # type: ignore[arg-type]
        inbox=inbox,
        contexts=ContextStore(settings.wechat_dir / "contexts.json"),
        converter=Converter(),  # type: ignore[arg-type]
        router=router,
        typing=typing,
        quote_cache=JsonRecordStore(tmp_path / "quotes.json", max_items=20),
    )
    stop = asyncio.Event()
    worker = asyncio.create_task(coordinator.inbox_worker(stop))
    try:
        await asyncio.sleep(0.08)
        assert inbox.counts()["pending"] == 1
        assert primary.sent == []
        assert fallback.sent == []

        fallback.set_connected(True)
        for _ in range(100):
            if inbox.counts()["pending"] == 0:
                break
            await asyncio.sleep(0.02)
        assert inbox.counts()["pending"] == 0
        assert primary.sent == []
        assert len(fallback.sent) == 1
        assert fallback.sent[0][0] == "converted once"
        await asyncio.sleep(0.08)
        assert len(primary.sent) + len(fallback.sent) == 1
    finally:
        stop.set()
        worker.cancel()
        await asyncio.gather(worker, return_exceptions=True)
        await dual.close()
        await router.media_fetcher.close()
        await typing.stop()


@pytest.mark.asyncio
async def test_dual_web_subscription_replies_and_switch_back_dedupe_by_reply_id(
    tmp_path: Path,
) -> None:
    primary = FakeEndpoint("gadget", connected=False)
    primary.last_error = "MuseAuthError"
    fallback = FakeEndpoint("web", connected=True)
    dual = DualMuseClient(
        primary,
        fallback,
        gadget_failure_grace_s=0.0,
        gadget_auth_grace_s=0.0,
        gadget_recovery_stable_s=0.02,
        state_poll_s=0.005,
    )
    reply_event = {
        "event": "message.assistant",
        "seq": 7,
        "payload": {
            "message_id": "assistant-switch-reply",
            "session_id": "session-fixed",
            "role": "assistant",
            "display_text": "reply during fallback",
        },
        "raw": {},
    }
    status_event = {
        "event": "agent.status",
        "seq": 6,
        "payload": {
            "session_id": "session-fixed",
            "status": "working",
        },
        "raw": {},
    }
    fallback.push_event(status_event)
    fallback.push_event(reply_event)
    iterator = dual.events()
    try:
        status = await asyncio.wait_for(iterator.__anext__(), timeout=1.0)
        assert status == status_event
        first = await asyncio.wait_for(iterator.__anext__(), timeout=1.0)
        assert first == reply_event
        assert dual.active_channel == "web"

        primary.set_connected(True)
        next_event = asyncio.create_task(iterator.__anext__())
        for _ in range(100):
            if dual.active_channel == "gadget":
                break
            await asyncio.sleep(0.005)
        assert dual.active_channel == "gadget"
        primary.push_event(reply_event)
        second = await asyncio.wait_for(next_event, timeout=1.0)
        assert second == reply_event
    finally:
        await iterator.aclose()
        await dual.close()

    router = _make_router(tmp_path)
    try:
        first_batch = await router.handle_event(first)
        replay = await router.handle_event(second)
        assert first_batch is not None
        assert [action.text for action in first_batch.actions] == [
            "reply during fallback"
        ]
        assert replay is None
    finally:
        await router.media_fetcher.close()


@pytest.mark.asyncio
async def test_dual_switches_without_inbound_and_uses_web_subscription() -> None:
    primary = FakeEndpoint("gadget", connected=True)
    fallback = FakeEndpoint("web", connected=False)
    event = {
        "event": "agent.status",
        "seq": 12,
        "payload": {
            "message_id": "status-during-failover",
            "session_id": "session-fixed",
            "status": "working",
        },
        "raw": {},
    }
    dual = DualMuseClient(
        primary,
        fallback,
        gadget_recovery_stable_s=0.02,
        state_poll_s=0.005,
    )
    iterator = dual.events()
    pending = asyncio.create_task(iterator.__anext__())
    next_pending: Optional[asyncio.Task[Any]] = None
    try:
        primary.set_connected(False)
        for _ in range(100):
            if dual.active_channel == "web":
                break
            await asyncio.sleep(0.005)
        assert dual.active_channel == "web"
        assert dual.channel_reason == "gadget_unavailable"
        assert fallback.connected is False

        fallback.set_connected(True)
        fallback.push_event(event)
        received = await asyncio.wait_for(pending, timeout=1.0)
        assert received == event
        assert dual.active_channel == "web"

        next_pending = asyncio.create_task(iterator.__anext__())
        primary.set_connected(True)
        for _ in range(100):
            if dual.active_channel == "gadget":
                break
            await asyncio.sleep(0.005)
        assert dual.active_channel == "gadget"
        assert dual.channel_reason == "gadget_recovered"
    finally:
        wait_tasks = [
            task
            for task in (pending, next_pending)
            if task is not None and not task.done()
        ]
        for task in wait_tasks:
            task.cancel()
        if wait_tasks:
            await asyncio.gather(*wait_tasks, return_exceptions=True)
        await iterator.aclose()
        await dual.close()


@pytest.mark.asyncio
async def test_dual_full_standby_buffer_applies_backpressure_without_dropping(
    monkeypatch,
) -> None:
    monkeypatch.setattr(
        "wechat_muse_bridge.dual_client.EVENT_BUFFER_ITEMS",
        1,
    )
    primary = FakeEndpoint("gadget", connected=True)
    fallback = FakeEndpoint("web", connected=True)
    dual = DualMuseClient(primary, fallback, state_poll_s=0.005)
    events = [
        {
            "event": "message.assistant",
            "seq": index,
            "payload": {
                "message_id": f"active-{index}",
                "session_id": "session-fixed",
            },
            "raw": {},
        }
        for index in range(1, 4)
    ]
    for event in events:
        primary.push_event(event)
    iterator = dual.events()
    try:
        first = await asyncio.wait_for(iterator.__anext__(), timeout=1.0)
        await asyncio.sleep(0.05)
        second = await asyncio.wait_for(iterator.__anext__(), timeout=1.0)
        third = await asyncio.wait_for(iterator.__anext__(), timeout=1.0)
        assert [first, second, third] == events
    finally:
        await iterator.aclose()
        await dual.close()


@pytest.mark.asyncio
async def test_dual_cookie_expiry_does_not_affect_gadget_or_primary_media(
    tmp_path: Path,
) -> None:
    primary = FakeEndpoint("gadget", connected=True)
    fallback = FakeEndpoint("web", connected=False)
    fallback.health_data = {
        "muse_backend": "web",
        "muse_backend_degraded": True,
        "muse_auth_state": "expired",
        "muse_web_retry_delay_s": 60.0,
    }
    dual = DualMuseClient(primary, fallback, fallback_connect_wait_s=0.01)
    url = "https://vm-fixture.metaaivm.com/media/raw/a.png?signature=secret"

    assert dual.owns_tunnel_media_url(url) is True
    media = await dual.download_tunnel_media(
        url,
        destination_dir=tmp_path / "files",
        max_bytes=1024,
        timeout_s=1.0,
    )
    assert media.via == "gadget"
    assert media.path.read_bytes() == b"gadget-media"
    assert fallback.download_calls == []

    ack = await dual.send_message("still on gadget")
    assert ack.message_id == "ack-gadget-1"
    assert len(primary.sent) == 1
    assert fallback.sent == []
    health = dual.health()
    assert health["muse_chat_channel"] == "gadget"
    assert health["muse_backend_degraded"] is False
    assert health["muse_chat_fallback_degraded"] is True
    assert health["muse_chat_fallback_auth_state"] == "expired"
    assert "secret" not in dict(health).__repr__()
    await dual.close()


@pytest.mark.asyncio
async def test_dual_gadget_subscription_continues_when_cookie_is_unavailable() -> None:
    primary = FakeEndpoint("gadget", connected=True)
    fallback = FakeEndpoint("web", connected=False)
    fallback.last_error = "MuseWebCookieError"
    event = {
        "event": "message.assistant",
        "seq": 9,
        "payload": {
            "message_id": "assistant-gadget-only",
            "session_id": "session-fixed",
            "role": "assistant",
            "display_text": "gadget remains primary",
        },
        "raw": {},
    }
    primary.push_event(event)
    dual = DualMuseClient(primary, fallback, state_poll_s=0.01)
    iterator = dual.events()
    try:
        received = await asyncio.wait_for(iterator.__anext__(), timeout=1.0)
    finally:
        await iterator.aclose()
        await dual.close()
    assert received == event
    assert dual.active_channel == "gadget"


@pytest.mark.asyncio
async def test_dual_media_403_uses_cookie_fallback(tmp_path: Path) -> None:
    primary = FakeEndpoint("gadget", connected=True)
    fallback = FakeEndpoint("web", connected=True)
    primary.fail_next_download(MuseTunnelMediaError("denied", status=403))
    fallback.download_payload = b"cookie-media"
    dual = DualMuseClient(primary, fallback)
    media = await dual.download_tunnel_media(
        "https://vm-fixture.metaaivm.com/media/raw/a.png?signature=secret",
        destination_dir=tmp_path / "files",
        max_bytes=1024,
        timeout_s=1.0,
    )
    assert media.via == "web"
    assert media.path.read_bytes() == b"cookie-media"
    assert len(primary.download_calls) == 1
    assert len(fallback.download_calls) == 1
    await dual.close()


@pytest.mark.asyncio
async def test_dual_chat_fallback_config_keeps_legacy_off_mode_and_single_gadget_tools(
    tmp_path: Path,
) -> None:
    base = {
        "BRIDGE_STATE_DIR": str(tmp_path),
        "MUSE_SESSION_ID": "session-fixed",
        "WECHAT_OWNER_IDS": "owner",
        "MUSE_BACKEND": "dual",
        "MUSE_WEB_COOKIE_FILE": str(tmp_path / "cookies-muse.txt"),
    }
    enabled_settings = Settings.from_env({**base, "DEVICE_TOOLS": "on"})
    assert enabled_settings.dual_chat_fallback is True
    assert enabled_settings.dual_gadget_failure_grace_s == 0.0
    assert enabled_settings.dual_gadget_recovery_stable_s == 10.0
    enabled = make_muse_client(enabled_settings)
    assert isinstance(enabled, DualMuseClient)
    assert isinstance(enabled._primary._backend, GadgetMuseBackend)
    assert isinstance(enabled._fallback._backend, WebMuseBackend)
    assert enabled._primary.purpose == "chat"
    assert enabled._fallback.purpose == "chat"
    assert enabled._fallback._backend.purpose == "chat"
    assert isinstance(enabled._primary._backend._device_tools, DeviceToolExecutor)
    assert not hasattr(enabled._fallback._backend, "_device_tools")
    health = enabled.health()
    assert health["muse_chat_channel"] == "gadget"
    assert health["muse_chat_fallback"] == "web"
    await enabled.close()

    disabled_settings = Settings.from_env(
        {**base, "DUAL_CHAT_FALLBACK": "off"}
    )
    assert disabled_settings.dual_chat_fallback is False
    disabled = make_muse_client(disabled_settings)
    assert not isinstance(disabled, DualMuseClient)
    assert isinstance(disabled._media_fallback, WebMediaFallback)
    assert disabled._media_fallback._backend.purpose == "media"
    await disabled.close()

    gadget = make_muse_client(
        Settings.from_env(
            {
                **base,
                "MUSE_BACKEND": "gadget",
                "DUAL_CHAT_FALLBACK": "on",
            }
        )
    )
    assert not isinstance(gadget, DualMuseClient)
    assert gadget._media_fallback is None
    await gadget.close()

    web = make_muse_client(
        Settings.from_env(
            {
                **base,
                "MUSE_BACKEND": "web",
                "DUAL_CHAT_FALLBACK": "on",
            }
        )
    )
    assert not isinstance(web, DualMuseClient)
    assert web._media_fallback is None
    await web.close()

    with pytest.raises(ValueError, match="DUAL_CHAT_FALLBACK"):
        Settings.from_env({**base, "DUAL_CHAT_FALLBACK": "sometimes"})
    with pytest.raises(ValueError, match="grace intervals"):
        Settings.from_env(
            {**base, "DUAL_GADGET_RECOVERY_STABLE_S": "3601"}
        )


@pytest.mark.asyncio
async def test_dual_send_with_no_connected_channel_is_known_undelivered() -> None:
    primary = FakeEndpoint("gadget", connected=False)
    fallback = FakeEndpoint("web", connected=False)
    dual = DualMuseClient(primary, fallback)
    assert dual.connected is False
    with pytest.raises(MuseUnavailable):
        await dual.send_message("keep queued")
    assert primary.sent == []
    assert fallback.sent == []
    await dual.close()
