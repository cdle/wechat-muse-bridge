from __future__ import annotations

import asyncio
import logging
import os
import tempfile
import time
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple
from urllib.parse import urlsplit

import httpx
import pytest

from wechat_muse_bridge.bridge import (
    BridgeCoordinator,
    EVENT_CONNECTION_AGE_MS_KEY,
    EVENT_JUST_RECONNECTED_KEY,
    EVENT_MUSE_STATUS_KEY,
    EVENT_RECEIVED_AT_KEY,
    EVENT_RECEIVED_WALL_MS_KEY,
    EVENT_SEQ_GAP_KEY,
    MediaFetcher,
    MuseReplyRouter,
    OutboundAction,
    ReplyBatch,
    TypingManager,
    presentation_url_candidates,
    validate_public_https_url,
)
from wechat_muse_bridge.config import Settings
from wechat_muse_bridge.ilink_client import (
    ContextTokenError,
    IlinkClient,
    IlinkSendResult,
)
from wechat_muse_bridge.media import ConvertedMessage
from wechat_muse_bridge.muse_client import (
    MuseImage,
    MuseTunnelMedia,
    MuseTunnelMediaError,
)
from wechat_muse_bridge.ilink_client import MediaError
from wechat_muse_bridge.push_server import PushServer
from wechat_muse_bridge.storage import (
    ContextStore,
    DurableInbox,
    JsonRecordStore,
    SeenStore,
)
from wechat_muse_bridge.text import FilePolicy, WidgetRegistry


def make_settings(tmp_path: Path, owners: Optional[set[str]] = None) -> Settings:
    return Settings(
        state_dir=tmp_path,
        muse_credentials_dir=tmp_path / "muse",
        muse_session_id="session-fixed",
        muse_vm_id=None,
        wechat_owner_ids=frozenset(owners or {"owner"}),
        wechat_api_base_url="https://ilinkai.weixin.qq.com",
        wechat_cdn_base_url="https://novac2c.cdn.weixin.qq.com/c2c",
        push_host="127.0.0.1",
        push_port=0,
        log_level="INFO",
        debug=False,
        typing_interval_s=0.01,
        typing_idle_timeout_s=0.2,
        max_inbound_file_bytes=1024 * 1024,
        max_download_bytes=2 * 1024 * 1024,
        max_outbound_file_bytes=1024 * 1024,
        max_extracted_text_chars=1000,
        stt_enabled=False,
        stt_model_path=None,
        stt_language=None,
        file_allowed_dirs=(),
    )


def make_router(
    tmp_path: Path,
    fetcher: Optional[MediaFetcher] = None,
    tunnel_media_source: Optional[Any] = None,
    *,
    stream_flush_delay_s: float = 0.5,
    stream_first_flush_chars: int = 80,
    stream_flush_chars: int = 240,
    stream_min_flush_chars: int = 12,
    stream_early_send_enabled: bool = False,
    stream_clock: Optional[Any] = None,
) -> MuseReplyRouter:
    files_dir = tmp_path / "files"
    files_dir.mkdir(exist_ok=True)
    outbound = tmp_path / "media" / "outbound"
    outbound.mkdir(parents=True, exist_ok=True)
    return MuseReplyRouter(
        session_id="session-fixed",
        owner_provider=lambda: "owner",
        widgets=WidgetRegistry(),
        outbound_seen=JsonRecordStore(tmp_path / "seen-out.json", max_items=100),
        selection_store=JsonRecordStore(tmp_path / "options.json", max_items=10),
        file_policy=FilePolicy([files_dir]),
        media_fetcher=fetcher or MediaFetcher(
            client=httpx.AsyncClient(
                transport=httpx.MockTransport(lambda request: httpx.Response(500))
            ),
            validator=lambda url: _identity_async(url),
        ),
        outbound_dir=outbound,
        max_outbound_file_bytes=1024 * 1024,
        tunnel_media_source=tunnel_media_source,
        tunnel_files_dir=files_dir,
        stream_flush_delay_s=stream_flush_delay_s,
        stream_first_flush_chars=stream_first_flush_chars,
        stream_flush_chars=stream_flush_chars,
        stream_min_flush_chars=stream_min_flush_chars,
        stream_early_send_enabled=stream_early_send_enabled,
        stream_clock=stream_clock,
    )


class FakeTunnelMediaSource:
    def __init__(
        self,
        *,
        vm_id: str = "vm-test",
        payload: bytes = b"tunnel-media",
        mime_type: str = "image/png",
        via: str = "gadget",
        error: Optional[BaseException] = None,
        block: Optional[asyncio.Event] = None,
    ) -> None:
        self.vm_id = vm_id
        self.payload = payload
        self.mime_type = mime_type
        self.via = via
        self.error = error
        self.block = block
        self.calls: List[str] = []

    def owns_tunnel_media_url(self, url: str) -> bool:
        parts = urlsplit(url)
        return (
            parts.scheme == "https"
            and (parts.hostname or "").lower()
            == f"{self.vm_id}.metaaivm.com"
        )

    async def download_tunnel_media(
        self,
        url: str,
        *,
        destination_dir: Path,
        max_bytes: int,
    ) -> MuseTunnelMedia:
        self.calls.append(url)
        if self.block is not None:
            await self.block.wait()
        if self.error is not None:
            raise self.error
        destination_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        descriptor, raw_path = tempfile.mkstemp(
            prefix=".tunnel-",
            suffix=".part",
            dir=str(destination_dir),
        )
        os.fchmod(descriptor, 0o600)
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(self.payload)
        return MuseTunnelMedia(
            path=Path(raw_path),
            mime_type=self.mime_type,
            size=len(self.payload),
            host=f"{self.vm_id}.metaaivm.com",
            via=self.via,
        )


async def _identity_async(value: str) -> str:
    return value


@pytest.mark.asyncio
async def test_router_renders_widget_options_and_file_markers(tmp_path: Path) -> None:
    router = make_router(tmp_path)
    allowed_file = tmp_path / "files" / "report.txt"
    allowed_file.write_text("report", encoding="utf-8")
    outside = tmp_path / "outside.txt"
    outside.write_text("outside", encoding="utf-8")
    event = {
        "event": "message.assistant",
        "payload": {
            "message_id": "assistant-1",
            "session_id": "session-fixed",
            "display_text": (
                "请选择\n[[hatch_widget:choice]]\n"
                f"[[wechat-file:{allowed_file}]]\n[[wechat-file:{outside}]]"
            ),
            "widgets": [
                {
                    "kind": "option",
                    "widget_id": "choice",
                    "data": {"options": ["第一项", "第二项"]},
                }
            ],
        },
    }
    batch = await router.handle_event(event)
    assert batch is not None
    assert batch.owner_id == "owner"
    assert batch.activate_choices == ("第一项", "第二项")
    assert batch.finish_typing is True
    assert batch.replace_choices is True
    texts = [action.text for action in batch.actions if action.text]
    assert any("① 第一项" in text for text in texts)
    assert any("路径不允许" in text for text in texts)
    files = [action.file_path for action in batch.actions if action.file_path]
    assert files == [allowed_file.resolve()]
    replay = await router.handle_event(event)
    assert replay is None


@pytest.mark.asyncio
async def test_assistant_reply_text_is_forwarded_verbatim(tmp_path: Path) -> None:
    router = make_router(tmp_path)
    display_text = "原文回答：你好！\n第二行保留。"
    batch = await router.handle_event(
        {
            "event": "message.assistant",
            "payload": {
                "message_id": "assistant-verbatim",
                "session_id": "session-fixed",
                "display_text": display_text,
            },
            "raw": {},
        }
    )
    assert batch is not None
    assert [action.text for action in batch.actions] == [display_text]
    assert batch.actions[0].file_path is None


@pytest.mark.asyncio
async def test_default_reply_is_accumulated_until_done_and_sent_once(
    tmp_path: Path,
) -> None:
    router = make_router(tmp_path)
    assert router.stream_early_send_enabled is False
    first = await router.handle_event(
        {
            "event": "delta.text_append",
            "payload": {
                "message_id": "full-reply",
                "session_id": "session-fixed",
                "text": "第一句。",
            },
        }
    )
    second = await router.handle_event(
        {
            "event": "delta.text_append",
            "payload": {
                "message_id": "full-reply",
                "session_id": "session-fixed",
                "text": "第二句！",
            },
        }
    )
    assert first is None and second is None
    assert router.next_stream_deadline() is None
    assert router.flush_due_streams() == []

    done = await router.handle_event(
        {
            "event": "delta.message_done",
            "payload": {
                "message_id": "full-reply",
                "session_id": "session-fixed",
            },
        }
    )
    assert done is not None
    assert done.done_received_at is not None
    assert [action.text for action in done.actions] == ["第一句。第二句！"]
    assert done.streamed is False
    assert done.finish_typing is True

    replay = await router.handle_event(
        {
            "event": "message.assistant",
            "payload": {
                "message_id": "full-reply",
                "session_id": "session-fixed",
                "display_text": "第一句。第二句！",
            },
        }
    )
    assert replay is None


@pytest.mark.asyncio
async def test_default_reply_over_2000_graphemes_splits_only_for_ilink_limit(
    tmp_path: Path,
) -> None:
    router = make_router(tmp_path)
    full = "字" * 2000 + "😀" * 2201
    batch = await router.handle_event(
        {
            "event": "message.assistant",
            "payload": {
                "message_id": "long-full-reply",
                "session_id": "session-fixed",
                "display_text": full,
            },
        }
    )
    assert batch is not None
    assert batch.streamed is False
    assert [len(action.text) for action in batch.actions] == [2000, 2000, 201]
    assert "".join(action.text for action in batch.actions) == full


@pytest.mark.asyncio
async def test_default_full_reply_preserves_cards_options_files_and_dedupe(
    tmp_path: Path,
) -> None:
    router = make_router(tmp_path)
    allowed_file = tmp_path / "files" / "report.txt"
    allowed_file.write_text("report", encoding="utf-8")
    raw = (
        "完成[[wechat-file:report.txt]]\n"
        "请选择\n[[hatch_widget:pick]]"
    )
    assert (
        await router.handle_event(
            {
                "event": "delta.text_append",
                "payload": {
                    "message_id": "full-with-extras",
                    "session_id": "session-fixed",
                    "text": raw,
                },
            }
        )
        is None
    )
    card = await router.handle_event(
        {
            "event": "delta.presentation",
            "payload": {
                "id": "full-reply-card",
                "role": "assistant",
                "kind": "external_link",
                "display_text": "资料",
                "data": {"url": "https://example.com/docs"},
            },
        }
    )
    assert card is not None
    assert card.actions[0].text == "资料\nhttps://example.com/docs"

    rendered = await router.handle_event(
        {
            "event": "message.assistant",
            "payload": {
                "message_id": "full-with-extras",
                "session_id": "session-fixed",
                "display_text": raw,
                "widgets": [
                    {
                        "kind": "option",
                        "widget_id": "pick",
                        "data": {"options": ["继续", "停止"]},
                    }
                ],
            },
        }
    )
    assert rendered is not None
    assert [action.text for action in rendered.actions if action.text] == [
        "完成\n请选择\n① 继续\n② 停止"
    ]
    assert [
        action.file_path
        for action in rendered.actions
        if action.file_path is not None
    ] == [allowed_file.resolve()]
    assert rendered.activate_choices == ("继续", "停止")
    assert (
        await router.handle_event(
            {
                "event": "message.assistant",
                "payload": {
                    "message_id": "full-with-extras",
                    "session_id": "session-fixed",
                    "display_text": raw,
                },
            }
        )
        is None
    )


@pytest.mark.asyncio
async def test_long_full_reply_keeps_typing_until_all_chunks_are_sent(
    tmp_path: Path,
) -> None:
    class BlockingIlink(FakeIlinkClient):
        def __init__(self) -> None:
            super().__init__()
            self.started = asyncio.Event()
            self.release = asyncio.Event()
            self.attempts: List[str] = []

        async def send_text(
            self,
            owner_id: str,
            text: str,
            **kwargs: Any,
        ) -> IlinkSendResult:
            self.attempts.append(text)
            if len(self.attempts) == 1:
                self.started.set()
                await self.release.wait()
            return await super().send_text(owner_id, text, **kwargs)

    coordinator, _, _ = make_coordinator(tmp_path)
    ilink = BlockingIlink()
    coordinator.ilink = ilink  # type: ignore[assignment]
    coordinator.typing.ilink = ilink  # type: ignore[assignment]
    coordinator.forwarding_enabled = True
    coordinator.router.owner_provider = coordinator.owner_provider
    coordinator.typing.interval_s = 0.02
    sender: Optional[asyncio.Task] = None
    try:
        coordinator.typing.begin("owner", "request-full-reply")
        deadline = asyncio.get_running_loop().time() + 1.0
        while (
            not any(status == 1 for _, status in ilink.typing)
            and asyncio.get_running_loop().time() < deadline
        ):
            await asyncio.sleep(0.005)
        assert coordinator.typing.pending_count() == 1

        full = "字" * 2000 + "😀" * 2201
        await coordinator.handle_muse_event(
            {
                "event": "delta.text_append",
                "payload": {
                    "message_id": "typing-full-reply",
                    "session_id": "session-fixed",
                    "text": full[:1800],
                },
            }
        )
        deadline = asyncio.get_running_loop().time() + 1.0
        while (
            len([status for _, status in ilink.typing if status == 1]) < 2
            and asyncio.get_running_loop().time() < deadline
        ):
            await asyncio.sleep(0.005)
        await coordinator.handle_muse_event(
            {
                "event": "delta.text_append",
                "payload": {
                    "message_id": "typing-full-reply",
                    "session_id": "session-fixed",
                    "text": full[1800:],
                },
            }
        )
        assert coordinator.outbound_queue.empty()
        assert len([status for _, status in ilink.typing if status == 1]) >= 2
        assert not any(status == 2 for _, status in ilink.typing)
        assert coordinator.typing.pending_count() == 1

        await coordinator.handle_muse_event(
            {
                "event": "message.assistant",
                "payload": {
                    "message_id": "typing-full-reply",
                    "session_id": "session-fixed",
                    "display_text": full,
                },
            }
        )
        batch = coordinator.outbound_queue.get_nowait()
        assert [len(action.text) for action in batch.actions] == [
            2000,
            2000,
            201,
        ]
        assert batch.finish_typing is True
        assert coordinator.typing.pending_count() == 1
        assert not any(status == 2 for _, status in ilink.typing)

        sender = asyncio.create_task(coordinator._send_batch(batch))
        await asyncio.wait_for(ilink.started.wait(), timeout=1.0)
        assert coordinator.typing.pending_count() == 1
        assert not any(status == 2 for _, status in ilink.typing)
        renewals_before = len(
            [status for _, status in ilink.typing if status == 1]
        )
        deadline = asyncio.get_running_loop().time() + 1.0
        while (
            len([status for _, status in ilink.typing if status == 1])
            <= renewals_before
            and asyncio.get_running_loop().time() < deadline
        ):
            await asyncio.sleep(0.005)
        assert len(
            [status for _, status in ilink.typing if status == 1]
        ) > renewals_before
        ilink.release.set()
        assert await asyncio.wait_for(sender, timeout=1.0) is True
        deadline = asyncio.get_running_loop().time() + 1.0
        while (
            not any(status == 2 for _, status in ilink.typing)
            and asyncio.get_running_loop().time() < deadline
        ):
            await asyncio.sleep(0.005)
    finally:
        ilink.release.set()
        if sender is not None:
            await asyncio.gather(sender, return_exceptions=True)
        await coordinator.typing.stop()

    assert [len(text) for text in ilink.attempts] == [2000, 2000, 201]
    assert any(status == 2 for _, status in ilink.typing)
    assert coordinator.typing.pending_count() == 0


@pytest.mark.asyncio
async def test_outbound_emoji_conversion_keeps_code_and_unknown_codes(
    tmp_path: Path,
) -> None:
    router = make_router(tmp_path)
    batch = await router.handle_event(
        {
            "event": "message.assistant",
            "payload": {
                "message_id": "assistant-emoji",
                "session_id": "session-fixed",
                "display_text": (
                    "你好[强] `[发呆]` [文件] jph.js "
                    "[未知] [害羞]"
                ),
            },
            "raw": {},
        }
    )
    assert batch is not None
    assert [action.text for action in batch.actions] == [
        "你好👍 `[发呆]` [文件] jph.js [未知] ☺️"
    ]

    coordinator, ilink, _ = make_coordinator(tmp_path)
    assert await coordinator._send_batch(batch)
    assert [text for _, text, _, _ in ilink.texts] == [
        "你好👍 `[发呆]` [文件] jph.js [未知] ☺️"
    ]

    direct = ReplyBatch(
        owner_id="owner",
        actions=(OutboundAction(text="直接发送[强]与[未定义]"),),
    )
    assert await coordinator._send_batch(direct)
    assert ilink.texts[-1][1] == "直接发送👍与[未定义]"

    coordinator.contexts.set_context("owner", "context-token")
    pushed = await coordinator.proactive_push(
        text="主动提醒[微笑] `[害羞]`"
    )
    assert pushed == {"ok": True, "parts": 1}
    assert ilink.texts[-1][1] == "主动提醒🙂 `[害羞]`"


@pytest.mark.asyncio
async def test_outbound_emoji_conversion_precedes_long_message_segmentation(
    tmp_path: Path,
) -> None:
    router = make_router(tmp_path)
    display_text = "字" * 1999 + "[强]" + "尾"
    batch = await router.handle_event(
        {
            "event": "message.assistant",
            "payload": {
                "message_id": "assistant-boundary",
                "session_id": "session-fixed",
                "display_text": display_text,
            },
            "raw": {},
        }
    )
    assert batch is not None
    texts = [action.text for action in batch.actions if action.text]
    assert texts == ["字" * 1999 + "👍", "尾"]
    assert "[强]" not in "".join(texts)


@pytest.mark.asyncio
async def test_streaming_emoji_shortcode_is_not_split_across_messages(
    tmp_path: Path,
) -> None:
    now = [0.0]
    router = make_router(
        tmp_path,
        stream_flush_delay_s=0.01,
        stream_first_flush_chars=64,
        stream_flush_chars=64,
        stream_min_flush_chars=1,
        stream_early_send_enabled=True,
        stream_clock=lambda: now[0],
    )
    base = {
        "session_id": "session-fixed",
        "message_id": "stream-emoji",
        "role": "assistant",
    }
    first = await router.handle_event(
        {
            "event": "delta.text_append",
            "payload": {**base, "text": "前缀[强"},
        }
    )
    assert first is None
    now[0] = 0.02
    prefix_batches = router.flush_due_streams()
    assert [
        action.text
        for batch in prefix_batches
        for action in batch.actions
    ] == ["前缀"]

    now[0] = 0.02
    completed = await router.handle_event(
        {
            "event": "delta.text_append",
            "payload": {**base, "text": "]"},
        }
    )
    assert completed is None
    now[0] = 0.04
    emoji_batches = router.flush_due_streams()
    assert [
        action.text
        for batch in emoji_batches
        for action in batch.actions
    ] == ["👍"]

    final = await router.handle_event(
        {
            "event": "message.assistant",
            "payload": {**base, "display_text": "前缀[强]"},
        }
    )
    assert final is not None
    assert final.stream_final is True
    assert final.actions == ()


@pytest.mark.asyncio
async def test_short_stream_flushes_on_done_and_logs_relative_timing(
    tmp_path: Path,
    caplog,
) -> None:
    caplog.set_level(logging.INFO, logger="wechat_muse_bridge.bridge")
    coordinator, ilink, _ = make_coordinator(
        tmp_path,
        stream_early_send_enabled=True,
    )
    coordinator.forwarding_enabled = True
    coordinator.router.owner_provider = coordinator.owner_provider
    now = [10.0]
    coordinator.router._stream_clock = lambda: now[0]

    await coordinator.handle_muse_event(
        {
            "event": "delta.text_append",
            "payload": {
                "message_id": "short-stream",
                "session_id": "session-fixed",
                "text": "短回复",
            },
        }
    )
    assert coordinator.outbound_queue.empty()
    assert coordinator.router.next_stream_deadline() is None

    now[0] += 0.60
    await coordinator.flush_due_streams()
    assert coordinator.outbound_queue.empty()
    now[0] += 0.05
    await coordinator.handle_muse_event(
        {
            "event": "message.assistant",
            "payload": {
                "message_id": "short-stream",
                "session_id": "session-fixed",
                "display_text": "短回复",
            },
        }
    )
    batch = coordinator.outbound_queue.get_nowait()
    assert [action.text for action in batch.actions] == ["短回复"]
    assert batch.streamed is True
    assert batch.stream_first is True
    assert batch.stream_final is True
    assert batch.finish_typing is True
    await coordinator._send_batch(batch)
    assert ilink.texts[-1][1] == "短回复"
    logs = caplog.text
    assert "event=first_delta" in logs
    assert "event=message_done" in logs
    assert "event=first_send_start" in logs
    assert "event=first_send_return" in logs
    assert "event=tail_sent" in logs
    assert "elapsed_ms=650" in logs
    assert "短回复" not in logs


@pytest.mark.asyncio
async def test_complete_sentence_append_sends_before_done_and_logs_roundtrip(
    tmp_path: Path,
    caplog,
) -> None:
    caplog.set_level(logging.INFO, logger="wechat_muse_bridge.bridge")
    coordinator, _, _ = make_coordinator(
        tmp_path,
        stream_early_send_enabled=True,
    )
    coordinator.forwarding_enabled = True
    coordinator.router.owner_provider = coordinator.owner_provider
    now = [20.0]
    coordinator.router._stream_clock = lambda: now[0]

    class SlowIlink(FakeIlinkClient):
        async def send_text(self, owner_id: str, text: str, **kwargs: Any) -> IlinkSendResult:
            now[0] += 2.0
            return await super().send_text(owner_id, text, **kwargs)

    ilink = SlowIlink()
    coordinator.ilink = ilink  # type: ignore[assignment]
    sentence = "现在是上午 11 点 51 分。"
    await coordinator.handle_muse_event(
        {
            "event": "delta.text_append",
            "payload": {
                "message_id": "complete-sentence",
                "session_id": "session-fixed",
                "text": sentence,
            },
        }
    )
    assert coordinator.outbound_queue.qsize() == 1
    early = coordinator.outbound_queue.get_nowait()
    assert [action.text for action in early.actions] == [sentence]
    assert early.finish_typing is False
    assert early.stream_first is True
    assert "event=sentence_ready" in caplog.text
    assert "first_send_start" not in caplog.text

    await coordinator._send_batch(early)
    now[0] += 0.05
    await coordinator.handle_muse_event(
        {
            "event": "message.assistant",
            "payload": {
                "message_id": "complete-sentence",
                "session_id": "session-fixed",
                "display_text": sentence,
            },
        }
    )
    final = coordinator.outbound_queue.get_nowait()
    assert final.actions == ()
    assert final.stream_final is True
    await coordinator._send_batch(final)

    logs = caplog.text
    assert "event=first_delta" in logs
    assert "event=sentence_ready" in logs
    assert "event=first_send_start" in logs
    assert "event=first_send_return" in logs
    assert "event=message_done" in logs
    assert "event=tail_sent" in logs
    assert "elapsed_ms=2000" in logs
    assert sentence not in logs
    timing_events = [
        record.getMessage().split("event=", 1)[1].split(",", 1)[0]
        for record in caplog.records
        if "reply stream timing" in record.getMessage()
    ]
    assert timing_events == [
        "first_delta",
        "sentence_ready",
        "first_send_start",
        "first_send_return",
        "message_done",
        "tail_sent",
    ]


@pytest.mark.asyncio
async def test_done_delivery_timing_breaks_down_queue_and_ilink_roundtrip(
    tmp_path: Path,
    caplog,
) -> None:
    caplog.set_level(logging.INFO, logger="wechat_muse_bridge.bridge")
    coordinator, _, _ = make_coordinator(tmp_path)
    coordinator.forwarding_enabled = True
    coordinator.router.owner_provider = coordinator.owner_provider
    now = [100.0]
    coordinator.router._stream_clock = lambda: now[0]

    class SlowIlink(FakeIlinkClient):
        async def send_text(self, owner_id: str, text: str, **kwargs: Any) -> IlinkSendResult:
            now[0] += 0.2
            return await super().send_text(owner_id, text, **kwargs)

    ilink = SlowIlink()
    coordinator.ilink = ilink  # type: ignore[assignment]
    text = "现在是上午 11 点 51 分。"
    await coordinator.handle_muse_event(
        {
            "event": "message.assistant",
            "payload": {
                "message_id": "done-timing",
                "session_id": "session-fixed",
                "display_text": text,
            },
            EVENT_RECEIVED_AT_KEY: 100.0,
            EVENT_MUSE_STATUS_KEY: "connected",
            EVENT_JUST_RECONNECTED_KEY: True,
            EVENT_CONNECTION_AGE_MS_KEY: 42,
            EVENT_SEQ_GAP_KEY: 3,
            EVENT_RECEIVED_WALL_MS_KEY: 1700000000123,
        }
    )
    assert coordinator.outbound_queue.qsize() == 1
    now[0] += 0.01
    worker = asyncio.create_task(coordinator.outbound_worker())
    try:
        await asyncio.wait_for(coordinator.outbound_queue.join(), timeout=1.0)
    finally:
        await coordinator.outbound_queue.put(None)
        await asyncio.gather(worker, return_exceptions=True)

    done_records = [
        record.getMessage()
        for record in caplog.records
        if "reply done timing" in record.getMessage()
    ]
    events = [
        message.split("event=", 1)[1].split(",", 1)[0]
        for message in done_records
    ]
    assert events == [
        "message_done_received",
        "outbound_enqueued",
        "outbound_dequeued",
        "done_send_start",
        "done_send_return",
        "done_tail_sent",
    ]
    for expected in (
        "muse_status=connected",
        "just_reconnected=1",
        "connection_age_ms=42",
        "seq_gap=3",
        "received_wall_ms=1700000000123",
    ):
        assert expected in caplog.text
    send_start = next(
        message for message in done_records if "event=done_send_start" in message
    )
    send_return = next(
        message for message in done_records if "event=done_send_return" in message
    )
    assert "elapsed_ms=10" in send_start
    assert "elapsed_ms=210" in send_return
    assert text not in caplog.text
    assert ilink.texts[-1][1] == text


@pytest.mark.asyncio
async def test_punctuation_only_is_not_treated_as_a_complete_sentence(
    tmp_path: Path,
) -> None:
    router = make_router(tmp_path)
    assert await router.handle_event(
        {
            "event": "delta.text_append",
            "payload": {
                "message_id": "punctuation-only",
                "session_id": "session-fixed",
                "text": "。",
            },
        }
    ) is None
    assert router.next_stream_deadline() is None


@pytest.mark.asyncio
async def test_stream_time_threshold_flushes_without_more_events(tmp_path: Path) -> None:
    now = [0.0]
    router = make_router(
        tmp_path,
        stream_flush_delay_s=0.5,
        stream_first_flush_chars=80,
        stream_flush_chars=240,
        stream_min_flush_chars=4,
        stream_early_send_enabled=True,
        stream_clock=lambda: now[0],
    )
    event = {
        "event": "delta.text_append",
        "payload": {
            "message_id": "timed-stream",
            "session_id": "session-fixed",
            "text": "正在处理任务",
        },
    }
    assert await router.handle_event(event) is None
    assert router.next_stream_deadline() == pytest.approx(0.5)
    now[0] = 0.49
    assert router.flush_due_streams() == []
    now[0] = 0.51
    batches = router.flush_due_streams()
    assert len(batches) == 1
    assert [action.text for action in batches[0].actions] == ["正在处理任务"]
    assert batches[0].stream_first is True
    assert batches[0].stream_final is False

    final = await router.handle_event(
        {
            "event": "delta.message_done",
            "payload": {
                "message_id": "timed-stream",
                "session_id": "session-fixed",
                "display_text": "正在处理任务",
            },
        }
    )
    assert final is not None
    assert final.actions == ()
    assert final.finish_typing is True
    assert final.stream_final is True


@pytest.mark.asyncio
async def test_streamed_segments_preserve_order_and_keep_2000_cluster_segmentation(
    tmp_path: Path,
) -> None:
    router = make_router(
        tmp_path,
        stream_flush_delay_s=60,
        stream_early_send_enabled=True,
    )
    first = await router.handle_event(
        {
            "event": "delta.text_append",
            "payload": {
                "message_id": "long-stream",
                "session_id": "session-fixed",
                "text": "第一句。第二",
            },
        }
    )
    second = await router.handle_event(
        {
            "event": "delta.text_append",
            "payload": {
                "message_id": "long-stream",
                "session_id": "session-fixed",
                "text": "句！第三句？",
            },
        }
    )
    assert first is not None and second is not None
    assert [action.text for action in first.actions] == ["第一句。"]
    assert [action.text for action in second.actions] == ["第二句！第三句？"]
    assert first.stream_first is True and second.stream_first is False

    prefix = "第一句。第二句！第三句？"
    full = prefix + "最后尾巴。" + ("😀" * 4100)
    final = await router.handle_event(
        {
            "event": "message.assistant",
            "payload": {
                "message_id": "long-stream",
                "session_id": "session-fixed",
                "display_text": full,
            },
        }
    )
    assert final is not None
    final_parts = [action.text for action in final.actions]
    assert [len(part) for part in final_parts] == [2000, 2000, 105]
    emitted = (
        [action.text for action in first.actions]
        + [action.text for action in second.actions]
        + final_parts
    )
    assert "".join(emitted) == full
    assert final.streamed is True
    assert final.stream_first is False
    assert final.stream_final is True
    assert final.finish_typing is True


@pytest.mark.asyncio
async def test_message_done_tail_and_later_assistant_full_do_not_resend(
    tmp_path: Path,
) -> None:
    router = make_router(
        tmp_path,
        stream_early_send_enabled=True,
    )
    early = await router.handle_event(
        {
            "event": "delta.text_append",
            "payload": {
                "message_id": "done-dedup",
                "session_id": "session-fixed",
                "text": "短句。",
            },
        }
    )
    assert early is not None
    assert [action.text for action in early.actions] == ["短句。"]

    done = await router.handle_event(
        {
            "event": "delta.message_done",
            "payload": {
                "message_id": "done-dedup",
                "session_id": "session-fixed",
                "display_text": "短句。尾巴",
            },
        }
    )
    assert done is not None
    assert [action.text for action in done.actions] == ["尾巴"]
    assert done.stream_final is True

    assistant_full = await router.handle_event(
        {
            "event": "message.assistant",
            "payload": {
                "message_id": "done-dedup",
                "session_id": "session-fixed",
                "display_text": "短句。尾巴",
            },
        }
    )
    assert assistant_full is None


@pytest.mark.asyncio
async def test_stream_holds_file_and_widget_markers_for_final_delivery(
    tmp_path: Path,
) -> None:
    router = make_router(
        tmp_path,
        stream_early_send_enabled=True,
    )
    allowed_file = tmp_path / "files" / "report.txt"
    allowed_file.write_text("report", encoding="utf-8")
    raw = (
        "结果。[[wechat-file:report.txt]]\n"
        "请选择\n[[hatch_widget:pick]]"
    )
    early = await router.handle_event(
        {
            "event": "delta.text_append",
            "payload": {
                "message_id": "marker-stream",
                "session_id": "session-fixed",
                "text": "结果。[[wechat-fi",
            },
        }
    )
    assert early is not None
    assert [action.text for action in early.actions] == ["结果。"]
    assert early.activate_choices == ()
    assert early.replace_choices is False
    assert (
        await router.handle_event(
            {
                "event": "delta.text_append",
                "payload": {
                    "message_id": "marker-stream",
                    "session_id": "session-fixed",
                    "text": "le:report.txt]]\n请选择\n[[hatch_widget:pi",
                },
            }
        )
        is None
    )
    assert (
        await router.handle_event(
            {
                "event": "delta.text_append",
                "payload": {
                    "message_id": "marker-stream",
                    "session_id": "session-fixed",
                    "text": "ck]]",
                },
            }
        )
        is None
    )

    final = await router.handle_event(
        {
            "event": "message.assistant",
            "payload": {
                "message_id": "marker-stream",
                "session_id": "session-fixed",
                "display_text": raw,
                "widgets": [
                    {
                        "kind": "option",
                        "widget_id": "pick",
                        "data": {"options": ["第一项", "第二项"]},
                    }
                ],
            },
        }
    )
    assert final is not None
    texts = [action.text for action in final.actions if action.text]
    assert texts == ["请选择\n① 第一项\n② 第二项"]
    assert all("[[" not in text for text in texts)
    assert [action.file_path for action in final.actions if action.file_path] == [
        allowed_file.resolve()
    ]
    assert final.activate_choices == ("第一项", "第二项")
    assert final.replace_choices is True


@pytest.mark.asyncio
async def test_tool_and_presentation_barriers_keep_text_card_and_options_in_order(
    tmp_path: Path,
) -> None:
    coordinator, _, _ = make_coordinator(
        tmp_path,
        stream_early_send_enabled=True,
    )
    coordinator.forwarding_enabled = True
    coordinator.router.owner_provider = coordinator.owner_provider

    await coordinator.handle_muse_event(
        {
            "event": "delta.text_append",
            "payload": {
                "message_id": "ordered-stream",
                "session_id": "session-fixed",
                "text": "准备查询",
            },
        }
    )
    assert coordinator.outbound_queue.empty()
    await coordinator.handle_muse_event(
        {
            "event": "tool.progress",
            "payload": {"session_id": "session-fixed", "tool": "search"},
        }
    )
    await coordinator.handle_muse_event(
        {
            "event": "delta.presentation",
            "payload": {
                "id": "external-card",
                "role": "assistant",
                "kind": "external_link",
                "display_text": "资料",
                "data": {"url": "https://example.com/docs"},
            },
        }
    )
    await coordinator.handle_muse_event(
        {
            "event": "message.assistant",
            "payload": {
                "message_id": "ordered-stream",
                "session_id": "session-fixed",
                "display_text": "准备查询\n请选择\n[[hatch_widget:pick]]",
                "widgets": [
                    {
                        "kind": "option",
                        "widget_id": "pick",
                        "data": {"options": ["继续", "停止"]},
                    }
                ],
            },
        }
    )
    batches = []
    while not coordinator.outbound_queue.empty():
        batches.append(coordinator.outbound_queue.get_nowait())
    assert len(batches) == 3
    assert [action.text for action in batches[0].actions] == ["准备查询"]
    assert batches[0].activate_choices == ()
    assert batches[1].actions[0].text == "资料\nhttps://example.com/docs"
    assert batches[1].activate_choices == ()
    assert batches[2].actions[0].text == "请选择\n① 继续\n② 停止"
    assert batches[2].activate_choices == ("继续", "停止")
    assert "准备查询" not in batches[2].actions[0].text


@pytest.mark.asyncio
async def test_slow_media_presentation_does_not_block_later_text_delivery(
    tmp_path: Path,
) -> None:
    coordinator, _, _ = make_coordinator(
        tmp_path,
        stream_early_send_enabled=True,
    )
    coordinator.forwarding_enabled = True
    coordinator.router.owner_provider = coordinator.owner_provider
    release = asyncio.Event()
    tunnel_source = FakeTunnelMediaSource(
        vm_id="vm-test",
        payload=b"slow-image",
        mime_type="image/png",
        block=release,
    )
    coordinator.router.tunnel_media_source = tunnel_source

    await coordinator.handle_muse_event(
        {
            "event": "delta.text_append",
            "payload": {
                "message_id": "media-priority",
                "session_id": "session-fixed",
                "text": "过渡文字",
            },
        }
    )
    presentation = {
        "event": "delta.presentation",
        "payload": {
            "id": "slow-media",
            "role": "assistant",
            "kind": "image",
            "data": {
                "images": [
                    {
                        "variants": {
                            "original": {
                                "url": "https://vm-test.metaaivm.com/media/raw/slow.png"
                            }
                        }
                    }
                ]
            },
        },
    }
    try:
        await coordinator.handle_muse_event(presentation)
        deadline = asyncio.get_running_loop().time() + 1.0
        while not tunnel_source.calls and asyncio.get_running_loop().time() < deadline:
            await asyncio.sleep(0.005)
        assert tunnel_source.calls

        await coordinator.handle_muse_event(
            {
                "event": "message.assistant",
                "payload": {
                    "message_id": "media-priority",
                    "session_id": "session-fixed",
                    "display_text": "过渡文字最终尾巴",
                },
            }
        )
        batches = []
        while not coordinator.outbound_queue.empty():
            batches.append(coordinator.outbound_queue.get_nowait())
        assert [batch.actions[0].text for batch in batches] == [
            "过渡文字",
            "最终尾巴",
        ]

        release.set()
        await coordinator.wait_background_tasks()
        batches = []
        while not coordinator.outbound_queue.empty():
            batches.append(coordinator.outbound_queue.get_nowait())
        assert len(batches) == 1
        assert batches[0].actions[0].file_path is not None
        assert batches[0].actions[0].media_kind == "image"
    finally:
        release.set()
        await coordinator.stop_background_tasks()


@pytest.mark.asyncio
async def test_terminal_event_drops_pending_stream_and_skips_queued_partial(
    tmp_path: Path,
) -> None:
    class BlockingIlink(FakeIlinkClient):
        def __init__(self) -> None:
            super().__init__()
            self.started = asyncio.Event()
            self.release = asyncio.Event()
            self.attempts: List[str] = []

        async def send_text(self, owner_id: str, text: str, **kwargs: Any) -> IlinkSendResult:
            self.attempts.append(text)
            if len(self.attempts) == 1:
                self.started.set()
                await self.release.wait()
            return await super().send_text(owner_id, text, **kwargs)

    coordinator, _, _ = make_coordinator(
        tmp_path,
        stream_early_send_enabled=True,
    )
    ilink = BlockingIlink()
    coordinator.ilink = ilink  # type: ignore[assignment]
    coordinator.forwarding_enabled = True
    coordinator.router.owner_provider = coordinator.owner_provider
    coordinator.typing.begin("owner", "request-terminal")
    worker = asyncio.create_task(coordinator.outbound_worker())
    try:
        await coordinator.handle_muse_event(
            {
                "event": "delta.text_append",
                "payload": {
                    "message_id": "interrupted-stream",
                    "session_id": "session-fixed",
                    "text": "第一段。",
                },
            }
        )
        await asyncio.wait_for(ilink.started.wait(), timeout=1.0)
        await coordinator.handle_muse_event(
            {
                "event": "delta.text_append",
                "payload": {
                    "message_id": "interrupted-stream",
                    "session_id": "session-fixed",
                    "text": "第二段。",
                },
            }
        )
        await coordinator.handle_muse_event(
            {
                "event": "task.status",
                "payload": {"session_id": "session-fixed", "status": "errored"},
            }
        )
        ilink.release.set()
        await asyncio.wait_for(coordinator.outbound_queue.join(), timeout=1.0)
        assert ilink.attempts == ["第一段。"]
        assert coordinator.router.next_stream_deadline() is None
        assert coordinator.typing.pending_count() == 0
    finally:
        await coordinator.outbound_queue.put(None)
        await asyncio.gather(worker, return_exceptions=True)
        await coordinator.typing.stop()


@pytest.mark.asyncio
async def test_normal_completion_flushes_pending_text_instead_of_dropping_it(
    tmp_path: Path,
) -> None:
    coordinator, _, _ = make_coordinator(
        tmp_path,
        stream_early_send_enabled=True,
    )
    coordinator.forwarding_enabled = True
    coordinator.router.owner_provider = coordinator.owner_provider
    await coordinator.handle_muse_event(
        {
            "event": "delta.text_append",
            "payload": {
                "message_id": "completed-stream",
                "session_id": "session-fixed",
                "text": "最终尾巴",
            },
        }
    )
    assert coordinator.outbound_queue.empty()
    await coordinator.handle_muse_event(
        {
            "event": "task.status",
            "payload": {"session_id": "session-fixed", "status": "completed"},
        }
    )
    await coordinator.handle_muse_event(
        {
            "event": "message.assistant",
            "payload": {
                "message_id": "completed-stream",
                "session_id": "session-fixed",
                "display_text": "最终尾巴",
            },
        }
    )
    batches = []
    while not coordinator.outbound_queue.empty():
        batches.append(coordinator.outbound_queue.get_nowait())
    assert len(batches) == 2
    assert [action.text for action in batches[0].actions] == ["最终尾巴"]
    assert batches[1].actions == ()
    assert batches[1].finish_typing is True


@pytest.mark.asyncio
async def test_delivery_failure_halts_remaining_stream_without_retry(
    tmp_path: Path,
) -> None:
    class FailFirstIlink(FakeIlinkClient):
        def __init__(self) -> None:
            super().__init__()
            self.attempts: List[str] = []

        async def send_text(self, owner_id: str, text: str, **kwargs: Any) -> IlinkSendResult:
            self.attempts.append(text)
            if len(self.attempts) == 1:
                raise RuntimeError("fixture delivery failure")
            return await super().send_text(owner_id, text, **kwargs)

    coordinator, _, _ = make_coordinator(
        tmp_path,
        stream_early_send_enabled=True,
    )
    ilink = FailFirstIlink()
    coordinator.ilink = ilink  # type: ignore[assignment]
    coordinator.forwarding_enabled = True
    coordinator.router.owner_provider = coordinator.owner_provider
    coordinator.typing.begin("owner", "request-failure")
    await coordinator.handle_muse_event(
        {
            "event": "delta.text_append",
            "payload": {
                "message_id": "failed-stream",
                "session_id": "session-fixed",
                "text": "第一段。",
            },
        }
    )
    await coordinator.handle_muse_event(
        {
            "event": "delta.text_append",
            "payload": {
                "message_id": "failed-stream",
                "session_id": "session-fixed",
                "text": "第二段。",
            },
        }
    )
    await coordinator.handle_muse_event(
        {
            "event": "message.assistant",
            "payload": {
                "message_id": "failed-stream",
                "session_id": "session-fixed",
                "display_text": "第一段。第二段。尾巴",
            },
        }
    )
    assert coordinator.outbound_queue.qsize() == 3
    worker = asyncio.create_task(coordinator.outbound_worker())
    try:
        await asyncio.wait_for(coordinator.outbound_queue.join(), timeout=1.0)
    finally:
        await coordinator.outbound_queue.put(None)
        await asyncio.gather(worker, return_exceptions=True)
        await coordinator.typing.stop()
    assert ilink.attempts == ["第一段。"]
    assert ilink.texts == []
    assert coordinator.typing.pending_count() == 0


@pytest.mark.asyncio
async def test_outbound_reply_id_is_persistently_deduplicated_across_restart(
    tmp_path: Path,
) -> None:
    event = {
        "event": "message.assistant",
        "payload": {
            "message_id": "reply-persistent-once",
            "session_id": "session-fixed",
            "display_text": "same reply",
        },
    }
    first_router = make_router(tmp_path)
    first = await first_router.handle_event(event)
    assert first is not None
    assert [action.text for action in first.actions] == ["same reply"]
    await first_router.media_fetcher.close()

    restarted_router = make_router(tmp_path)
    replay = await restarted_router.handle_event(event)
    assert replay is None
    await restarted_router.media_fetcher.close()


@pytest.mark.asyncio
async def test_outbound_delivery_failure_marks_ambiguous_and_never_resends(
    tmp_path: Path,
    caplog,
) -> None:
    class FailingIlink(FakeIlinkClient):
        def __init__(self) -> None:
            super().__init__()
            self.attempts: List[str] = []

        async def send_text(
            self,
            owner_id: str,
            text: str,
            **kwargs: Any,
        ) -> IlinkSendResult:
            self.attempts.append(text)
            raise TimeoutError("fixture response lost")

    coordinator, _, _ = make_coordinator(tmp_path)
    failing = FailingIlink()
    coordinator.ilink = failing  # type: ignore[assignment]
    coordinator.forwarding_enabled = True
    coordinator.router.owner_provider = coordinator.owner_provider
    caplog.set_level(logging.WARNING, logger="wechat_muse_bridge.bridge")
    event = {
        "event": "message.assistant",
        "payload": {
            "message_id": "reply-ambiguous-once",
            "session_id": "session-fixed",
            "display_text": "send once only",
        },
    }
    worker = asyncio.create_task(coordinator.outbound_worker())
    try:
        await coordinator.handle_muse_event(event)
        await asyncio.wait_for(coordinator.outbound_queue.join(), timeout=1.0)
    finally:
        await coordinator.outbound_queue.put(None)
        await asyncio.gather(worker, return_exceptions=True)
        await coordinator.typing.stop()

    assert failing.attempts == ["send once only"]
    record = coordinator.router.outbound_seen.get("assistant:reply-ambiguous-once")
    assert isinstance(record, dict)
    assert record["state"] == "ambiguous"
    assert "WeChat outbound delivery ambiguous" in caplog.text
    assert "result=ambiguous" in caplog.text
    await coordinator.handle_muse_event(event)
    assert failing.attempts == ["send once only"]


@pytest.mark.asyncio
async def test_interrupted_outbound_claim_is_marked_ambiguous_on_restart(
    tmp_path: Path,
    caplog,
) -> None:
    event = {
        "event": "message.assistant",
        "payload": {
            "message_id": "reply-interrupted-once",
            "session_id": "session-fixed",
            "display_text": "claimed before crash",
        },
    }
    first_router = make_router(tmp_path)
    assert await first_router.handle_event(event) is not None
    await first_router.media_fetcher.close()

    restarted_router = make_router(tmp_path)
    caplog.set_level(logging.WARNING, logger="wechat_muse_bridge.bridge")
    restarted_router.recover_interrupted_outbound()
    record = restarted_router.outbound_seen.get("assistant:reply-interrupted-once")
    assert isinstance(record, dict)
    assert record["state"] == "ambiguous"
    assert "WeChat outbound delivery ambiguous" in caplog.text
    assert "reason=process_interrupted" in caplog.text
    assert await restarted_router.handle_event(event) is None
    await restarted_router.media_fetcher.close()


@pytest.mark.asyncio
async def test_completed_history_wrong_session_and_user_events_do_not_stream(
    tmp_path: Path,
) -> None:
    now = [100.0]
    router = make_router(tmp_path, stream_clock=lambda: now[0])
    router.outbound_seen.put("assistant:history-reply", {"handled_at": 0})
    assert await router.handle_event(
        {
            "event": "delta.text_append",
            "payload": {
                "message_id": "history-reply",
                "session_id": "session-fixed",
                "text": "历史内容。",
            },
        }
    ) is None
    assert await router.handle_event(
        {
            "event": "delta.text_append",
            "payload": {
                "message_id": "wrong-session",
                "session_id": "other-session",
                "text": "不应发送。",
            },
        }
    ) is None
    assert await router.handle_event(
        {
            "event": "delta.text_append",
            "payload": {
                "role": "user",
                "message_id": "bridge-echo",
                "session_id": "session-fixed",
                "text": "回声。",
            },
        }
    ) is None
    assert router.next_stream_deadline() is None
    router.owner_provider = lambda: None
    assert await router.handle_event(
        {
            "event": "delta.text_append",
            "payload": {
                "message_id": "no-owner",
                "session_id": "session-fixed",
                "text": "无主人。",
            },
        }
    ) is None
    assert router.flush_due_streams() == []


@pytest.mark.asyncio
async def test_runtime_event_worker_flushes_due_stream_without_another_event(
    tmp_path: Path,
) -> None:
    from wechat_muse_bridge.runtime import _muse_event_worker

    coordinator, ilink, _ = make_coordinator(
        tmp_path,
        stream_early_send_enabled=True,
    )
    coordinator.forwarding_enabled = True
    coordinator.router.owner_provider = coordinator.owner_provider
    coordinator.router.stream_flush_delay_s = 0.02
    coordinator.router.stream_min_flush_chars = 3
    queue: asyncio.Queue = asyncio.Queue()
    stop = asyncio.Event()
    event_worker = asyncio.create_task(
        _muse_event_worker(
            event_queue=queue,
            coordinator=coordinator,
            stop=stop,
        )
    )
    outbound_worker = asyncio.create_task(coordinator.outbound_worker())
    try:
        await queue.put(
            {
                "event": "delta.text_append",
                "payload": {
                    "message_id": "timer-stream",
                    "session_id": "session-fixed",
                    "text": "无需新事件",
                },
            }
        )
        deadline = asyncio.get_running_loop().time() + 1.0
        while not ilink.texts and asyncio.get_running_loop().time() < deadline:
            await asyncio.sleep(0.005)
        assert ilink.texts
        assert ilink.texts[-1][1] == "无需新事件"
    finally:
        stop.set()
        event_worker.cancel()
        await asyncio.gather(event_worker, return_exceptions=True)
        await coordinator.outbound_queue.put(None)
        await asyncio.gather(outbound_worker, return_exceptions=True)


@pytest.mark.asyncio
async def test_presentation_download_success_and_url_fallback(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            content=b"file-content",
            headers={"content-type": "application/pdf"},
        )

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    fetcher = MediaFetcher(client=http_client, validator=_identity_async)
    tunnel_source = FakeTunnelMediaSource()
    router = make_router(
        tmp_path,
        fetcher=fetcher,
        tunnel_media_source=tunnel_source,
    )
    event = {
        "event": "delta.presentation",
        "payload": {
            "id": "presentation-1",
            "role": "assistant",
            "kind": "file",
            "display_text": "报告",
            "data": {
                "file": {
                    "filename": "report.pdf",
                    "variants": {"original": "https://files.example/report.pdf"},
                }
            },
        },
    }
    batch = await router.handle_event(event)
    assert batch is not None and batch.finish_typing is True
    assert len(batch.actions) == 1
    assert batch.actions[0].file_path is not None
    assert batch.actions[0].file_path.read_bytes() == b"file-content"
    assert batch.actions[0].media_kind == "file"

    failing_client = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda request: httpx.Response(500))
    )
    (tmp_path / "fallback").mkdir()
    fallback_tunnel = FakeTunnelMediaSource()
    failing_router = make_router(
        tmp_path / "fallback",
        fetcher=MediaFetcher(client=failing_client, validator=_identity_async),
        tunnel_media_source=fallback_tunnel,
    )
    fallback_event = {
        "event": "delta.presentation",
        "payload": {
            "id": "presentation-2",
            "role": "assistant",
            "kind": "file",
            "display_text": "报告",
            "data": {
                "file": {
                    "filename": "report.pdf",
                    "variants": {"original": "https://files.example/report.pdf"},
                }
            },
        },
    }
    fallback = await failing_router.handle_event(fallback_event)
    assert fallback is not None
    assert fallback.actions[0].text == "报告\nhttps://files.example/report.pdf"
    assert tunnel_source.calls == []
    assert fallback_tunnel.calls == []
    await http_client.aclose()
    await failing_client.aclose()


def test_presentation_url_candidates_rank_original_and_demote_thumbnails() -> None:
    payload = {
        "data": {
            "avatar": {"url": "https://cdn.example/avatar.jpg"},
            "thumbnail": {"url": "https://cdn.example/thumb.jpg"},
            "preview": {"url": "https://cdn.example/preview.jpg"},
            "path": "https://cdn.example/path.bin",
            "src": "https://cdn.example/src.bin",
            "download": "https://cdn.example/download.bin",
            "url": "https://cdn.example/url.bin",
            "large": "https://cdn.example/large.jpg",
            "original": {"url": "https://cdn.example/original.jpg"},
        }
    }
    urls = presentation_url_candidates(payload)
    assert list(urls[:6]) == [
        "https://cdn.example/original.jpg",
        "https://cdn.example/large.jpg",
        "https://cdn.example/url.bin",
        "https://cdn.example/download.bin",
        "https://cdn.example/src.bin",
        "https://cdn.example/path.bin",
    ]
    assert set(urls[6:]) == {
        "https://cdn.example/thumb.jpg",
        "https://cdn.example/preview.jpg",
        "https://cdn.example/avatar.jpg",
    }


@pytest.mark.parametrize(
    ("presentation_kind", "content_type", "expected_kind", "extension"),
    [
        ("image", "image/png", "image", ".png"),
        ("video", "video/mp4", "video", ".mp4"),
        ("audio", "audio/mpeg", "file", ".mp3"),
        ("file", "image/png", "image", ".png"),
        ("file", "video/mp4", "video", ".mp4"),
        ("file", "application/pdf", "file", ".pdf"),
    ],
)
@pytest.mark.asyncio
async def test_presentation_media_kinds_download_nested_original_url(
    tmp_path: Path,
    presentation_kind: str,
    content_type: str,
    expected_kind: str,
    extension: str,
) -> None:
    requested: List[str] = []
    payload_bytes = f"{presentation_kind}-{expected_kind}".encode("utf-8")

    def handler(request: httpx.Request) -> httpx.Response:
        requested.append(str(request.url))
        return httpx.Response(
            200,
            content=payload_bytes,
            headers={"content-type": content_type},
        )

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    fetcher = MediaFetcher(client=http_client, validator=_identity_async)
    router = make_router(tmp_path, fetcher=fetcher)
    original_url = f"https://cdn.example/media/original{extension}"
    event = {
        "event": "delta.presentation",
        "payload": {
            "id": f"presentation-{presentation_kind}-{expected_kind}-{extension}",
            "role": "assistant",
            "kind": presentation_kind,
            "display_text": "用户看到的标题",
            "data": {
                "profile": {
                    "avatar": {"url": "https://cdn.example/avatar.png"},
                    "thumbnail": {"url": "https://cdn.example/thumb.jpg"},
                },
                "gallery": [
                    {"preview": {"url": "https://cdn.example/preview.jpg"}},
                    {
                        "variants": {
                            "original": {
                                "download": original_url,
                            }
                        }
                    },
                ],
            },
        },
    }
    batch = await router.handle_event(event)
    assert batch is not None and batch.finish_typing is True
    assert requested == [original_url]
    assert len(batch.actions) == 1
    action = batch.actions[0]
    assert action.text == ""
    assert action.file_path is not None
    assert action.file_path.read_bytes() == payload_bytes
    assert action.file_path.suffix == extension
    assert action.media_kind == expected_kind
    await http_client.aclose()


@pytest.mark.asyncio
async def test_presentation_without_url_is_silent_and_logs_shape(
    tmp_path: Path,
    caplog,
) -> None:
    caplog.set_level(logging.WARNING, logger="wechat_muse_bridge.bridge")
    http_client = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda request: httpx.Response(500))
    )
    router = make_router(
        tmp_path,
        fetcher=MediaFetcher(client=http_client, validator=_identity_async),
    )
    secret_value = "raw-value-that-must-not-be-logged"
    batch = await router.handle_event(
        {
            "event": "delta.presentation",
            "payload": {
                "id": "presentation-no-url",
                "role": "assistant",
                "kind": "image",
                "display_text": "ピア冬夜挥手",
                "data": {
                    "gallery": [
                        {
                            "resource": {
                                "preview": {
                                    "signed": secret_value,
                                    "hint": "image",
                                }
                            }
                        }
                    ]
                },
            },
        }
    )
    assert batch is None
    logs = caplog.text
    assert "presentation media has no URL" in logs
    assert "kind=image" in logs
    for key in ("data", "gallery", "resource", "preview", "signed", "hint", "str"):
        assert key in logs
    assert secret_value not in logs
    await http_client.aclose()


@pytest.mark.parametrize("failure", ["status_403", "status_404", "timeout", "size_limit"])
@pytest.mark.asyncio
async def test_presentation_tunnel_failure_is_silent_and_logged(
    tmp_path: Path,
    caplog,
    failure: str,
) -> None:
    caplog.set_level(logging.WARNING, logger="wechat_muse_bridge.bridge")
    public_requested: List[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        public_requested.append(str(request.url))
        return httpx.Response(500)

    if failure == "status_403":
        error: BaseException = MuseTunnelMediaError("rejected", status=403)
        expected_status = "403"
        expected_error = "MuseTunnelMediaError"
    elif failure == "status_404":
        error = MuseTunnelMediaError("missing", status=404)
        expected_status = "404"
        expected_error = "MuseTunnelMediaError"
    elif failure == "timeout":
        error = TimeoutError("tunnel media timed out")
        expected_status = "none"
        expected_error = "TimeoutError"
    else:
        error = MuseTunnelMediaError("tunnel media exceeds size limit")
        expected_status = "none"
        expected_error = "MuseTunnelMediaError"

    tunnel_source = FakeTunnelMediaSource(
        vm_id="vm-uuid",
        error=error,
    )
    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    router = make_router(
        tmp_path,
        fetcher=MediaFetcher(client=http_client, validator=_identity_async),
        tunnel_media_source=tunnel_source,
    )
    internal_url = (
        "https://vm-uuid.metaaivm.com/media/raw/secret-image.png"
        "?signature=INTERNAL-SECRET"
    )
    event = {
        "event": "delta.presentation",
        "payload": {
            "id": "presentation-metaaivm",
            "role": "assistant",
            "kind": "image",
            "display_text": "ピア冬夜挥手",
            "data": {
                "images": [
                    {
                        "variants": {
                            "original": {
                                "url": internal_url,
                            }
                        }
                    }
                ]
            },
        },
    }
    batch = await router.handle_event(event)
    assert batch is None
    assert tunnel_source.calls == [internal_url]
    assert public_requested == []
    logs = caplog.text
    assert logs.count("presentation tunnel media failed") == 1
    assert "kind=image" in logs
    assert "host=vm-uuid.metaaivm.com" in logs
    assert "own_vm=True" in logs
    assert f"status={expected_status}" in logs
    assert f"error={expected_error}" in logs
    assert "images" not in logs
    assert "variants" not in logs
    assert "original" not in logs
    assert "INTERNAL-SECRET" not in logs
    assert "/media/raw/secret-image.png" not in logs
    assert internal_url not in logs

    replay = await router.handle_event(event)
    assert replay is None
    assert caplog.text.count("presentation tunnel media failed") == 1
    assert tunnel_source.calls == [internal_url]
    assert public_requested == []
    await http_client.aclose()


@pytest.mark.asyncio
async def test_presentation_dual_tunnel_failure_is_silent_and_logs_both_backends(
    tmp_path: Path,
    caplog,
) -> None:
    caplog.set_level(logging.WARNING, logger="wechat_muse_bridge.bridge")
    combined = MuseTunnelMediaError(
        "gadget and cookie backends failed",
        status=403,
        primary_status=403,
        fallback_status=None,
        primary_error="MuseTunnelMediaError",
        fallback_error="MuseWebCookieError",
    )
    tunnel_source = FakeTunnelMediaSource(vm_id="vm-uuid", error=combined)
    http_client = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda request: httpx.Response(500))
    )
    router = make_router(
        tmp_path,
        fetcher=MediaFetcher(client=http_client, validator=_identity_async),
        tunnel_media_source=tunnel_source,
    )
    internal_url = (
        "https://vm-uuid.metaaivm.com/media/raw/dual-failure.png"
        "?signature=DUAL-SECRET"
    )
    event = {
        "event": "delta.presentation",
        "payload": {
            "id": "presentation-dual-failure",
            "role": "assistant",
            "kind": "image",
            "data": {
                "images": [
                    {"variants": {"original": {"url": internal_url}}}
                ]
            },
        },
    }
    assert await router.handle_event(event) is None
    assert tunnel_source.calls == [internal_url]
    logs = caplog.text
    assert logs.count("presentation tunnel media failed") == 1
    assert "status=403" in logs
    assert "fallback_status=none" in logs
    assert "fallback_error=MuseWebCookieError" in logs
    assert "fallback=push" in logs
    assert "DUAL-SECRET" not in logs
    assert internal_url not in logs

    assert await router.handle_event(event) is None
    assert tunnel_source.calls == [internal_url]
    assert caplog.text.count("presentation tunnel media failed") == 1
    await http_client.aclose()


@pytest.mark.parametrize(
    ("presentation_kind", "content_type", "expected_kind", "extension"),
    [
        ("image", "image/webp", "image", ".webp"),
        ("video", "video/mp4", "video", ".mp4"),
        ("audio", "audio/mpeg", "file", ".mp3"),
        ("file", "application/pdf", "file", ".pdf"),
    ],
)
@pytest.mark.asyncio
async def test_presentation_tunnel_success_sends_real_media(
    tmp_path: Path,
    caplog,
    presentation_kind: str,
    content_type: str,
    expected_kind: str,
    extension: str,
) -> None:
    caplog.set_level(logging.INFO, logger="wechat_muse_bridge.bridge")
    public_requested: List[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        public_requested.append(str(request.url))
        return httpx.Response(500)

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    payload_bytes = f"tunnel-{presentation_kind}".encode("utf-8")
    tunnel_source = FakeTunnelMediaSource(
        vm_id="vm-uuid",
        payload=payload_bytes,
        mime_type=content_type,
    )
    router = make_router(
        tmp_path,
        fetcher=MediaFetcher(client=http_client, validator=_identity_async),
        tunnel_media_source=tunnel_source,
    )
    internal_url = (
        f"https://vm-uuid.metaaivm.com/media/raw/original{extension}"
        "?signature=TUNNEL-SECRET"
    )
    collection = {
        "image": "images",
        "video": "videos",
        "audio": "audio",
        "file": "files",
    }[presentation_kind]
    event = {
        "event": "delta.presentation",
        "payload": {
            "id": f"tunnel-{presentation_kind}",
            "role": "assistant",
            "kind": presentation_kind,
            "display_text": f"生成 {presentation_kind}",
            "data": {
                collection: [
                    {
                        "variants": {
                            "original": {
                                "url": internal_url,
                            }
                        }
                    }
                ]
            },
        },
    }
    batch = await router.handle_event(event)
    assert batch is not None and batch.finish_typing is True
    assert len(batch.actions) == 1
    action = batch.actions[0]
    assert action.text == ""
    assert action.file_path is not None
    assert action.file_path.parent == (tmp_path / "files").resolve()
    assert action.file_path.read_bytes() == payload_bytes
    assert action.file_path.suffix == extension
    assert action.media_kind == expected_kind
    assert tunnel_source.calls == [internal_url]
    assert public_requested == []
    logs = caplog.text
    assert "presentation tunnel media delivered" in logs
    assert "host=vm-uuid.metaaivm.com" in logs
    assert "status=200" in logs
    assert "TUNNEL-SECRET" not in logs
    assert internal_url not in logs

    replay = await router.handle_event(event)
    assert replay is None
    assert tunnel_source.calls == [internal_url]
    await http_client.aclose()


@pytest.mark.asyncio
async def test_presentation_cookie_fallback_success_logs_via_and_delivers_once(
    tmp_path: Path,
    caplog,
) -> None:
    caplog.set_level(logging.INFO, logger="wechat_muse_bridge.bridge")
    tunnel_source = FakeTunnelMediaSource(
        vm_id="vm-uuid",
        payload=b"cookie-fallback-image",
        mime_type="image/png",
        via="web",
    )
    http_client = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda request: httpx.Response(500))
    )
    router = make_router(
        tmp_path,
        fetcher=MediaFetcher(client=http_client, validator=_identity_async),
        tunnel_media_source=tunnel_source,
    )
    internal_url = (
        "https://vm-uuid.metaaivm.com/media/raw/fallback.png"
        "?signature=COOKIE-SECRET"
    )
    event = {
        "event": "delta.presentation",
        "payload": {
            "id": "presentation-cookie-fallback",
            "role": "assistant",
            "kind": "image",
            "display_text": "fallback",
            "data": {
                "images": [
                    {"variants": {"original": {"url": internal_url}}}
                ]
            },
        },
    }
    batch = await router.handle_event(event)
    assert batch is not None and batch.finish_typing is True
    assert len(batch.actions) == 1
    action = batch.actions[0]
    assert action.text == ""
    assert action.file_path is not None
    assert action.file_path.read_bytes() == b"cookie-fallback-image"
    assert action.media_kind == "image"
    assert tunnel_source.calls == [internal_url]
    logs = caplog.text
    assert "presentation tunnel media delivered" in logs
    assert "via=web" in logs
    assert "COOKIE-SECRET" not in logs

    assert await router.handle_event(event) is None
    assert tunnel_source.calls == [internal_url]
    await http_client.aclose()


@pytest.mark.asyncio
async def test_presentation_foreign_vm_host_never_uses_tunnel_or_public_download(
    tmp_path: Path,
    caplog,
) -> None:
    caplog.set_level(logging.WARNING, logger="wechat_muse_bridge.bridge")
    public_requested: List[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        public_requested.append(str(request.url))
        return httpx.Response(500)

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    tunnel_source = FakeTunnelMediaSource(vm_id="vm-own")
    router = make_router(
        tmp_path,
        fetcher=MediaFetcher(client=http_client, validator=_identity_async),
        tunnel_media_source=tunnel_source,
    )
    foreign_url = (
        "https://vm-other.metaaivm.com/media/raw/secret.png"
        "?signature=FOREIGN-SECRET"
    )
    batch = await router.handle_event(
        {
            "event": "delta.presentation",
            "payload": {
                "id": "tunnel-foreign-vm",
                "role": "assistant",
                "kind": "image",
                "display_text": "外部 VM 图片",
                "data": {
                    "images": [
                        {
                            "variants": {
                                "original": {
                                    "url": foreign_url,
                                }
                            }
                        }
                    ]
                },
            },
        }
    )
    assert batch is None
    assert tunnel_source.calls == []
    assert public_requested == []
    logs = caplog.text
    assert "presentation tunnel media failed" in logs
    assert "kind=image" in logs
    assert "host=vm-other.metaaivm.com" in logs
    assert "own_vm=False" in logs
    assert "error=foreign_vm_host" in logs
    assert "FOREIGN-SECRET" not in logs
    assert foreign_url not in logs
    await http_client.aclose()


@pytest.mark.asyncio
async def test_typing_continues_while_tunnel_media_is_downloading(
    tmp_path: Path,
) -> None:
    coordinator, ilink, _ = make_coordinator(tmp_path)
    coordinator.forwarding_enabled = True
    coordinator.typing.interval_s = 0.01
    coordinator.typing.begin("owner", "wechat-typing-during-download")
    release = asyncio.Event()
    tunnel_source = FakeTunnelMediaSource(
        vm_id="vm-test",
        payload=b"slow-image",
        mime_type="image/png",
        block=release,
    )
    coordinator.router.tunnel_media_source = tunnel_source
    event = {
        "event": "delta.presentation",
        "payload": {
            "id": "tunnel-slow",
            "role": "assistant",
            "kind": "image",
            "display_text": "慢图片",
            "data": {
                "images": [
                    {
                        "variants": {
                            "original": {
                                "url": "https://vm-test.metaaivm.com/media/raw/slow.png"
                            }
                        }
                    }
                ]
            },
        },
    }
    await coordinator.handle_muse_event(event)
    try:
        deadline = asyncio.get_running_loop().time() + 1.0
        while (
            not tunnel_source.calls
            and asyncio.get_running_loop().time() < deadline
        ):
            await asyncio.sleep(0.005)
        assert tunnel_source.calls
        deadline = asyncio.get_running_loop().time() + 1.0
        while (
            len([status for _, status in ilink.typing if status == 1]) < 2
            and asyncio.get_running_loop().time() < deadline
        ):
            await asyncio.sleep(0.005)
        assert len([status for _, status in ilink.typing if status == 1]) >= 2
        assert not any(status == 2 for _, status in ilink.typing)
        assert coordinator.typing.pending_count() == 1

        await coordinator.handle_muse_event(event)
        assert tunnel_source.calls == [
            "https://vm-test.metaaivm.com/media/raw/slow.png"
        ]

        release.set()
        await coordinator.wait_background_tasks()
        assert coordinator.outbound_queue.qsize() == 1
        assert not any(status == 2 for _, status in ilink.typing)
        assert coordinator.typing.pending_count() == 1

        coordinator.typing.finish("owner", count=1)
        deadline = asyncio.get_running_loop().time() + 1.0
        while (
            not any(status == 2 for _, status in ilink.typing)
            and asyncio.get_running_loop().time() < deadline
        ):
            await asyncio.sleep(0.005)
        assert any(status == 2 for _, status in ilink.typing)
    finally:
        release.set()
        await coordinator.stop_background_tasks()
        await coordinator.typing.stop()


@pytest.mark.asyncio
async def test_presentation_download_failure_logs_host_only(
    tmp_path: Path,
    caplog,
) -> None:
    caplog.set_level(logging.WARNING, logger="wechat_muse_bridge.bridge")
    http_client = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda request: httpx.Response(500))
    )
    router = make_router(
        tmp_path,
        fetcher=MediaFetcher(client=http_client, validator=_identity_async),
    )
    signed_url = (
        "https://files.example/private/asset.png"
        "?signature=VERY-SECRET&expires=999"
    )
    batch = await router.handle_event(
        {
            "event": "delta.presentation",
            "payload": {
                "id": "presentation-download-failure",
                "role": "assistant",
                "kind": "image",
                "display_text": "照片",
                "data": {
                    "gallery": [
                        {
                            "variants": {
                                "original": {
                                    "download": signed_url,
                                }
                            }
                        }
                    ]
                },
            },
        }
    )
    assert batch is not None and batch.finish_typing is True
    assert batch.actions[0].text == "照片\n" + signed_url
    assert "Muse App" not in batch.actions[0].text
    logs = caplog.text
    assert "presentation media unavailable" in logs
    assert "kind=image" in logs
    assert "host=files.example" in logs
    assert "url[files.example]" in logs
    for key in ("data", "gallery", "variants", "original", "download"):
        assert key in logs
    for secret in (
        "https://",
        "VERY-SECRET",
        "/private/asset.png",
        "signature=",
        "expires=",
        signed_url,
    ):
        assert secret not in logs
    await http_client.aclose()


@pytest.mark.asyncio
async def test_typing_manager_starts_renews_and_cancels() -> None:
    calls: List[Tuple[str, int]] = []

    class FakeIlink:
        async def update_typing(
            self,
            owner_id: str,
            *,
            status: int,
            context_token: Optional[str] = None,
            **kwargs: Any,
        ) -> bool:
            calls.append((owner_id, status))
            return True

    manager = TypingManager(
        ilink=FakeIlink(),  # type: ignore[arg-type]
        interval_s=0.01,
        idle_timeout_s=1.0,
    )
    manager.begin("owner", "message-1")
    deadline = asyncio.get_running_loop().time() + 1.0
    while (
        len([status for _, status in calls if status == 1]) < 2
        and asyncio.get_running_loop().time() < deadline
    ):
        await asyncio.sleep(0.005)
    manager.finish("owner", "message-1")
    deadline = asyncio.get_running_loop().time() + 1.0
    while (
        not any(status == 2 for _, status in calls)
        and asyncio.get_running_loop().time() < deadline
    ):
        await asyncio.sleep(0.005)
    starts = [status for _, status in calls if status == 1]
    cancels = [status for _, status in calls if status == 2]
    assert len(starts) >= 2
    assert len(cancels) == 1
    await manager.stop()


@pytest.mark.asyncio
async def test_inbound_typing_starts_while_conversion_and_forwarding_are_blocked(
    tmp_path: Path,
    caplog,
) -> None:
    caplog.set_level(logging.INFO, logger="wechat_muse_bridge.bridge")
    settings = make_settings(tmp_path)
    settings.ensure_directories()
    typing_started = asyncio.Event()
    typing_release = asyncio.Event()
    conversion_started = asyncio.Event()
    conversion_release = asyncio.Event()
    forwarded = asyncio.Event()
    timing_calls: List[Dict[str, Any]] = []

    class TypingIlink:
        async def update_typing(
            self,
            owner_id: str,
            *,
            status: int,
            context_token: Optional[str] = None,
            **kwargs: Any,
        ) -> bool:
            timing_calls.append(dict(kwargs))
            if status == 1:
                typing_started.set()
                await typing_release.wait()
            return True

    class SlowConverter:
        async def convert(self, *args: Any, **kwargs: Any) -> ConvertedMessage:
            conversion_started.set()
            await conversion_release.wait()
            return ConvertedMessage(text="hello", images=())

    class ReadyMuse:
        connected = True
        status = "connected"
        vm_id_current = "vm-test"
        device_id_current = "gadget-abcdef"

        async def wait_connected(self) -> None:
            return None

        async def send_message(self, text: str, images: Any = ()) -> Any:
            forwarded.set()
            return type("Ack", (), {"message_id": "ack"})()

    ilink = TypingIlink()
    typing = TypingManager(
        ilink=ilink,  # type: ignore[arg-type]
        interval_s=10,
        idle_timeout_s=600,
    )
    coordinator = BridgeCoordinator(
        settings=settings,
        ilink=ilink,  # type: ignore[arg-type]
        muse=ReadyMuse(),  # type: ignore[arg-type]
        inbox=DurableInbox(settings.queue_dir),
        contexts=ContextStore(settings.wechat_dir / "contexts.json"),
        converter=SlowConverter(),  # type: ignore[arg-type]
        router=make_router(tmp_path),
        typing=typing,
        quote_cache=JsonRecordStore(tmp_path / "quotes.json", max_items=20),
    )
    message = {
        "message_id": "m-typing-first",
        "from_user_id": "owner",
        "item_list": [{"type": 1, "text_item": {"text": "hello"}}],
    }
    coordinator.inbox.enqueue(message, "owner")
    stop = asyncio.Event()
    worker = asyncio.create_task(coordinator.inbox_worker(stop))
    poll_returned_at = time.monotonic()
    coordinator.notify_incoming(
        {"owner_id": "owner", "id": "m-typing-first"},
        poll_return_at=poll_returned_at,
    )
    await asyncio.wait_for(typing_started.wait(), timeout=1.0)
    await asyncio.wait_for(conversion_started.wait(), timeout=1.0)
    assert typing_started.is_set()
    assert conversion_started.is_set()
    assert not forwarded.is_set()
    assert "event=poll_return" in caplog.text
    assert timing_calls
    assert timing_calls[0].get("timing_base") == pytest.approx(
        poll_returned_at,
        abs=0.001,
    )
    assert len(str(timing_calls[0].get("timing_id", ""))) == 12

    typing_release.set()
    conversion_release.set()
    await asyncio.wait_for(forwarded.wait(), timeout=1.0)
    await asyncio.sleep(0.02)
    coordinator.typing.finish("owner", "m-typing-first")
    await coordinator.typing.stop()
    stop.set()
    worker.cancel()
    await asyncio.gather(worker, return_exceptions=True)


@pytest.mark.asyncio
async def test_typing_timing_chain_uses_poll_return_as_zero(
    tmp_path: Path,
    caplog,
) -> None:
    caplog.set_level(logging.INFO)
    sent = 0

    class FakeApi:
        async def send_typing(
            self,
            user_id: str,
            typing_ticket: str,
            status: int,
        ) -> None:
            nonlocal sent
            assert user_id == "owner"
            assert typing_ticket == "offline-typing-ticket"
            sent += 1
            await asyncio.sleep(0.005)

    contexts = ContextStore(tmp_path / "contexts.json")
    contexts.set_typing_ticket("owner", "offline-typing-ticket")
    ilink = IlinkClient(
        api=FakeApi(),  # type: ignore[arg-type]
        cdn_base_url="https://novac2c.cdn.weixin.qq.com/c2c",
        context_store=contexts,
        max_outbound_file_bytes=1024,
    )
    manager = TypingManager(
        ilink=ilink,  # type: ignore[arg-type]
        interval_s=10,
        idle_timeout_s=600,
    )
    manager.begin(
        "owner",
        "request-timing-chain",
        poll_return_at=time.monotonic(),
    )
    deadline = time.monotonic() + 1.0
    while sent < 1 and time.monotonic() < deadline:
        await asyncio.sleep(0.005)
    manager.finish("owner", "request-timing-chain")
    await manager.stop()
    assert sent == 1

    timing_lines = [
        line
        for line in caplog.messages
        if line.startswith("typing timing ")
    ]
    assert len(timing_lines) == 3
    assert "event=poll_return" in timing_lines[0]
    assert "event=typing_send_start" in timing_lines[1]
    assert "attempt=1" in timing_lines[1]
    assert "event=typing_send_return" in timing_lines[2]
    assert "outcome=ok" in timing_lines[2]
    identifiers = {
        part
        for line in timing_lines
        for part in line.split()
        if part.startswith("id=")
    }
    assert len(identifiers) == 1
    assert next(iter(identifiers)) != "id=request-timing-chain"
    combined = "\n".join(timing_lines)
    assert "owner" not in combined
    assert "request-timing-chain" not in combined
    assert "offline-typing-ticket" not in combined


@pytest.mark.asyncio
async def test_direct_typing_begin_does_not_fabricate_poll_return_log(
    caplog,
) -> None:
    caplog.set_level(logging.INFO, logger="wechat_muse_bridge.bridge")

    class FakeIlink:
        async def update_typing(self, *args: Any, **kwargs: Any) -> bool:
            return True

    manager = TypingManager(
        ilink=FakeIlink(),  # type: ignore[arg-type]
        interval_s=10,
        idle_timeout_s=600,
    )
    manager.begin("owner", "not-from-poll")
    await asyncio.sleep(0)
    manager.finish("owner", "not-from-poll")
    await manager.stop()
    assert "event=poll_return" not in caplog.text


@pytest.mark.asyncio
async def test_typing_begin_is_idempotent_and_forward_done_is_logged_once(
    caplog,
) -> None:
    caplog.set_level(logging.INFO, logger="wechat_muse_bridge.bridge")

    class FakeIlink:
        async def update_typing(self, *args: Any, **kwargs: Any) -> bool:
            return True

    manager = TypingManager(
        ilink=FakeIlink(),  # type: ignore[arg-type]
        interval_s=10,
        idle_timeout_s=600,
    )
    started = time.monotonic() - 0.02
    manager.begin(
        "owner-private",
        "message-private-id",
        poll_return_at=started,
    )
    manager.begin(
        "owner-private",
        "message-private-id",
        poll_return_at=started,
    )
    await asyncio.sleep(0.01)
    manager.note_forward_complete(
        "owner-private",
        "message-private-id",
        outcome="ok",
    )
    manager.note_forward_complete(
        "owner-private",
        "message-private-id",
        outcome="ok",
    )
    manager.finish("owner-private", "message-private-id")
    await manager.stop()

    lines = [
        line
        for line in caplog.messages
        if line.startswith("typing timing ")
    ]
    assert len([line for line in lines if "event=poll_return" in line]) == 1
    forward_lines = [
        line for line in lines if "event=forward_done" in line
    ]
    assert len(forward_lines) == 1
    assert "outcome=ok" in forward_lines[0]
    combined = "\n".join(lines)
    assert "owner-private" not in combined
    assert "message-private-id" not in combined


@pytest.mark.asyncio
async def test_typing_activity_does_not_trigger_extra_updates() -> None:
    calls: List[Tuple[str, int]] = []
    first_call = asyncio.Event()

    class FakeIlink:
        async def update_typing(
            self,
            owner_id: str,
            *,
            status: int,
            context_token: Optional[str] = None,
            **kwargs: Any,
        ) -> bool:
            calls.append((owner_id, status))
            if status == 1:
                first_call.set()
            return True

    manager = TypingManager(
        ilink=FakeIlink(),  # type: ignore[arg-type]
        interval_s=0.2,
        idle_timeout_s=1.0,
    )
    manager.begin("owner", "message-1")
    await asyncio.wait_for(first_call.wait(), timeout=1.0)
    for _ in range(20):
        manager.observe(
            "owner",
            {
                "event": "delta.text_append",
                "payload": {"role": "assistant", "message_id": "reply-1"},
            },
        )
        await asyncio.sleep(0)
    assert [status for _, status in calls] == [1]
    manager.finish("owner", "message-1")
    await asyncio.sleep(0.02)
    assert [status for _, status in calls] == [1, 2]
    await manager.stop()


@pytest.mark.asyncio
async def test_app_user_message_starts_typing_until_reply_delivered() -> None:
    calls: List[Tuple[str, int]] = []

    class FakeIlink:
        async def update_typing(
            self,
            owner_id: str,
            *,
            status: int,
            context_token: Optional[str] = None,
        ) -> bool:
            calls.append((owner_id, status))
            return True

    manager = TypingManager(
        ilink=FakeIlink(),  # type: ignore[arg-type]
        interval_s=0.01,
        idle_timeout_s=1.0,
        session_id="session-fixed",
    )
    manager.observe(
        "owner",
        {
            "event": "message.user",
            "payload": {
                "role": "user",
                "session_id": "another-session",
                "message_id": "foreign-user",
            },
        },
    )
    await asyncio.sleep(0.03)
    assert calls == []

    manager.observe(
        "owner",
        {
            "event": "message.user",
            "payload": {
                "role": "user",
                "session_id": "session-fixed",
                "message_id": "app-user-1",
            },
        },
    )
    deadline = asyncio.get_running_loop().time() + 1.0
    while (
        len([status for _, status in calls if status == 1]) < 2
        and asyncio.get_running_loop().time() < deadline
    ):
        await asyncio.sleep(0.005)
    assert len([status for _, status in calls if status == 1]) >= 2
    assert manager.pending_count() == 1

    manager.observe(
        "owner",
        {
            "event": "message.assistant",
            "payload": {
                "session_id": "session-fixed",
                "message_id": "assistant-1",
                "display_text_ready": True,
            },
        },
    )
    await asyncio.sleep(0.025)
    assert not any(status == 2 for _, status in calls)

    manager.finish("owner", count=1)
    deadline = asyncio.get_running_loop().time() + 1.0
    while (
        not any(status == 2 for _, status in calls)
        and asyncio.get_running_loop().time() < deadline
    ):
        await asyncio.sleep(0.005)
    assert any(status == 2 for _, status in calls)
    assert manager.pending_count() == 0
    await manager.stop()


@pytest.mark.asyncio
async def test_agent_status_starts_and_terminal_states_stop_typing() -> None:
    calls: List[Tuple[str, int]] = []

    class FakeIlink:
        async def update_typing(
            self,
            owner_id: str,
            *,
            status: int,
            context_token: Optional[str] = None,
        ) -> bool:
            calls.append((owner_id, status))
            return True

    manager = TypingManager(
        ilink=FakeIlink(),  # type: ignore[arg-type]
        interval_s=0.01,
        idle_timeout_s=1.0,
        session_id="session-fixed",
    )
    manager.observe(
        "owner",
        {
            "event": "agent.status",
            "payload": {
                "session_id": "session-fixed",
                "activity_code": "working",
            },
        },
    )
    deadline = asyncio.get_running_loop().time() + 1.0
    while (
        not any(status == 1 for _, status in calls)
        and asyncio.get_running_loop().time() < deadline
    ):
        await asyncio.sleep(0.005)
    assert any(status == 1 for _, status in calls)

    manager.observe(
        "owner",
        {
            "event": "task.status",
            "payload": {"session_id": "session-fixed", "status": "interrupted"},
        },
    )
    deadline = asyncio.get_running_loop().time() + 1.0
    while (
        not any(status == 2 for _, status in calls)
        and asyncio.get_running_loop().time() < deadline
    ):
        await asyncio.sleep(0.005)
    assert any(status == 2 for _, status in calls)
    assert manager.pending_count() == 0

    manager.observe(
        "owner",
        {
            "event": "agent.status",
            "payload": {
                "session_id": "session-fixed",
                "activity_code": "responding",
                "task_id": "task-2",
            },
        },
    )
    deadline = asyncio.get_running_loop().time() + 1.0
    while (
        len([status for _, status in calls if status == 1]) < 2
        and asyncio.get_running_loop().time() < deadline
    ):
        await asyncio.sleep(0.005)
    assert len([status for _, status in calls if status == 1]) >= 2

    manager.observe(
        "owner",
        {
            "event": "agent.status",
            "payload": {
                "session_id": "session-fixed",
                "activity_code": "needs_approval",
                "task_id": "task-2",
            },
        },
    )
    deadline = asyncio.get_running_loop().time() + 1.0
    while (
        len([status for _, status in calls if status == 2]) < 2
        and asyncio.get_running_loop().time() < deadline
    ):
        await asyncio.sleep(0.005)
    assert len([status for _, status in calls if status == 2]) >= 2
    assert manager.pending_count() == 0
    await manager.stop()


@pytest.mark.asyncio
async def test_long_task_renews_without_events_and_activity_resets_timeout() -> None:
    calls: List[Tuple[str, int]] = []

    class FakeIlink:
        async def update_typing(
            self,
            owner_id: str,
            *,
            status: int,
            context_token: Optional[str] = None,
        ) -> bool:
            calls.append((owner_id, status))
            return True

    manager = TypingManager(
        ilink=FakeIlink(),  # type: ignore[arg-type]
        interval_s=0.01,
        idle_timeout_s=0.16,
        session_id="session-fixed",
    )
    manager.observe(
        "owner",
        {
            "event": "agent.status",
            "payload": {
                "session_id": "session-fixed",
                "activity_code": "working",
                "task_id": "long-task",
            },
        },
    )
    deadline = asyncio.get_running_loop().time() + 1.0
    while (
        len([status for _, status in calls if status == 1]) < 2
        and asyncio.get_running_loop().time() < deadline
    ):
        await asyncio.sleep(0.005)
    await asyncio.sleep(0.07)
    assert len([status for _, status in calls if status == 1]) >= 4
    assert not any(status == 2 for _, status in calls)

    manager.observe(
        "owner",
        {
            "event": "task.status",
            "payload": {
                "session_id": "session-fixed",
                "status": "waiting_for_subagents",
            },
        },
    )
    await asyncio.sleep(0.09)
    assert not any(status == 2 for _, status in calls)

    manager.observe(
        "owner",
        {
            "event": "tool.progress",
            "payload": {"session_id": "session-fixed", "tool": "wait"},
        },
    )
    await asyncio.sleep(0.09)
    assert not any(status == 2 for _, status in calls)
    assert manager.pending_count() == 1

    deadline = asyncio.get_running_loop().time() + 1.0
    while (
        not any(status == 2 for _, status in calls)
        and asyncio.get_running_loop().time() < deadline
    ):
        await asyncio.sleep(0.005)
    assert any(status == 2 for _, status in calls)
    assert manager.pending_count() == 0
    await manager.stop()


@pytest.mark.asyncio
async def test_typing_replay_and_bridge_echo_do_not_restart(tmp_path: Path) -> None:
    calls: List[Tuple[str, int]] = []

    class FakeIlink:
        async def update_typing(
            self,
            owner_id: str,
            *,
            status: int,
            context_token: Optional[str] = None,
        ) -> bool:
            calls.append((owner_id, status))
            return True

    seen_path = tmp_path / "typing_seen.json"
    manager = TypingManager(
        ilink=FakeIlink(),  # type: ignore[arg-type]
        interval_s=0.01,
        idle_timeout_s=1.0,
        session_id="session-fixed",
        seen_store=JsonRecordStore(seen_path, max_items=100),
    )
    manager.note_outbound("owner", "bridge-ack")
    manager.observe(
        "owner",
        {
            "event": "message.user",
            "payload": {
                "role": "user",
                "session_id": "session-fixed",
                "message_id": "bridge-ack",
            },
        },
    )
    manager.observe(
        "owner",
        {
            "event": "delta.text_append",
            "payload": {
                "session_id": "session-fixed",
                "message_id": "history-delta",
                "text": "old",
            },
        },
    )
    await asyncio.sleep(0.03)
    assert calls == []
    assert manager.pending_count() == 0

    app_event = {
        "event": "message.user",
        "payload": {
            "role": "user",
            "session_id": "session-fixed",
            "message_id": "app-user-2",
        },
    }
    manager.observe("owner", app_event)
    deadline = asyncio.get_running_loop().time() + 1.0
    while (
        not any(status == 1 for _, status in calls)
        and asyncio.get_running_loop().time() < deadline
    ):
        await asyncio.sleep(0.005)
    for _ in range(5):
        manager.observe("owner", app_event)
    assert manager.pending_count() == 1
    manager.finish("owner", count=1)
    deadline = asyncio.get_running_loop().time() + 1.0
    while (
        not any(status == 2 for _, status in calls)
        and asyncio.get_running_loop().time() < deadline
    ):
        await asyncio.sleep(0.005)
    starts = len([status for _, status in calls if status == 1])
    await asyncio.sleep(0.03)
    assert len([status for _, status in calls if status == 1]) == starts

    manager.observe(
        "owner",
        {
            "event": "agent.status",
            "payload": {
                "session_id": "session-fixed",
                "activity_code": "working",
                "task_id": "completed-task",
            },
        },
    )
    deadline = asyncio.get_running_loop().time() + 1.0
    while (
        len([status for _, status in calls if status == 1]) <= starts
        and asyncio.get_running_loop().time() < deadline
    ):
        await asyncio.sleep(0.005)
    manager.finish("owner", count=1)
    deadline = asyncio.get_running_loop().time() + 1.0
    while (
        len([status for _, status in calls if status == 2]) < 2
        and asyncio.get_running_loop().time() < deadline
    ):
        await asyncio.sleep(0.005)
    await manager.stop()

    replay_calls: List[Tuple[str, int]] = []

    class ReplayIlink:
        async def update_typing(
            self,
            owner_id: str,
            *,
            status: int,
            context_token: Optional[str] = None,
        ) -> bool:
            replay_calls.append((owner_id, status))
            return True

    replay_manager = TypingManager(
        ilink=ReplayIlink(),  # type: ignore[arg-type]
        interval_s=0.01,
        idle_timeout_s=1.0,
        session_id="session-fixed",
        seen_store=JsonRecordStore(seen_path, max_items=100),
    )
    replay_manager.observe("owner", app_event)
    replay_manager.observe(
        "owner",
        {
            "event": "agent.status",
            "payload": {
                "session_id": "session-fixed",
                "activity_code": "working",
                "task_id": "completed-task",
            },
        },
    )
    await asyncio.sleep(0.03)
    assert replay_calls == []
    assert replay_manager.pending_count() == 0
    await replay_manager.stop()


@pytest.mark.asyncio
async def test_coordinator_starts_typing_for_app_activity_without_wechat_forwarding(
    tmp_path: Path,
) -> None:
    coordinator, ilink, _ = make_coordinator(tmp_path)
    assert coordinator.active_owner == "owner"
    assert coordinator.forwarding_enabled is False

    await coordinator.handle_muse_event(
        {
            "event": "message.user",
            "payload": {
                "role": "user",
                "session_id": "session-fixed",
                "message_id": "app-from-ui",
            },
        }
    )
    deadline = asyncio.get_running_loop().time() + 1.0
    while (
        ("owner", 1) not in ilink.typing
        and asyncio.get_running_loop().time() < deadline
    ):
        await asyncio.sleep(0.005)
    assert ("owner", 1) in ilink.typing
    assert coordinator.typing.pending_count() == 1

    await coordinator.handle_muse_event(
        {
            "event": "task.status",
            "payload": {"session_id": "session-fixed", "status": "errored"},
        }
    )
    deadline = asyncio.get_running_loop().time() + 1.0
    while (
        ("owner", 2) not in ilink.typing
        and asyncio.get_running_loop().time() < deadline
    ):
        await asyncio.sleep(0.005)
    assert ("owner", 2) in ilink.typing
    assert coordinator.typing.pending_count() == 0
    await coordinator.typing.stop()


@pytest.mark.asyncio
async def test_bridge_inbound_echo_does_not_duplicate_typing(
    tmp_path: Path,
    caplog,
) -> None:
    caplog.set_level(logging.INFO, logger="wechat_muse_bridge.bridge")
    muse = QueueTestMuse(connected=True)
    coordinator, ilink, inbox, _ = make_queue_coordinator(tmp_path, muse)
    inbox.enqueue(
        {
            "message_id": "m-echo",
            "from_user_id": "owner",
            "item_list": [{"type": 1, "text_item": {"text": "hello"}}],
        },
        "owner",
    )
    coordinator.notify_incoming({"owner_id": "owner", "id": "m-echo"})
    stop = asyncio.Event()
    worker = asyncio.create_task(coordinator.inbox_worker(stop))
    deadline = asyncio.get_running_loop().time() + 1.0
    while (
        not muse.sent
        and asyncio.get_running_loop().time() < deadline
    ):
        await asyncio.sleep(0.005)
    assert muse.sent
    assert coordinator.typing.pending_count() == 1
    assert "event=forward_done" in caplog.text
    assert "outcome=ok" in caplog.text

    await coordinator.handle_muse_event(
        {
            "event": "message.user",
            "payload": {
                "role": "user",
                "session_id": "session-fixed",
                "message_id": "ack",
            },
        }
    )
    assert coordinator.typing.pending_count() == 1
    coordinator.typing.finish("owner", count=1)
    deadline = asyncio.get_running_loop().time() + 1.0
    while (
        ("owner", 2) not in ilink.typing
        and asyncio.get_running_loop().time() < deadline
    ):
        await asyncio.sleep(0.005)
    assert ("owner", 2) in ilink.typing
    assert coordinator.typing.pending_count() == 0

    stop.set()
    worker.cancel()
    await asyncio.gather(worker, return_exceptions=True)
    await coordinator.typing.stop()


class FakeIlinkClient:
    def __init__(self) -> None:
        self.texts: List[Tuple[str, str, Optional[str], bool]] = []
        self.media: List[Tuple[str, Path, str, Optional[str], bool]] = []
        self.typing: List[Tuple[str, int]] = []

    async def send_text(
        self,
        owner_id: str,
        text: str,
        *,
        context_token: Optional[str] = None,
        require_context: bool = False,
        client_id: Optional[str] = None,
    ) -> IlinkSendResult:
        self.texts.append((owner_id, text, context_token, require_context))
        return IlinkSendResult(client_id=client_id or "c", server_message_id=str(len(self.texts)))

    async def send_media(
        self,
        owner_id: str,
        path: Path,
        *,
        media_kind: str = "auto",
        caption: str = "",
        context_token: Optional[str] = None,
        require_context: bool = False,
    ) -> IlinkSendResult:
        self.media.append((owner_id, path, media_kind, context_token, require_context))
        return IlinkSendResult(client_id="m", server_message_id="media-id")

    async def update_typing(
        self,
        owner_id: str,
        *,
        status: int,
        context_token: Optional[str] = None,
        **kwargs: Any,
    ) -> bool:
        self.typing.append((owner_id, status))
        return True


class FakeMuse:
    connected = False
    status = "starting"
    vm_id_current = None
    device_id_current = "gadget-abcdef"

    def __init__(self) -> None:
        self.sent: List[Tuple[str, Tuple[MuseImage, ...]]] = []

    async def wait_connected(self) -> None:
        await asyncio.Event().wait()

    async def send_message(self, text: str, images: Sequence[MuseImage] = ()) -> Any:
        self.sent.append((text, tuple(images)))
        raise AssertionError("send_message should not be called while disconnected")


def make_coordinator(
    tmp_path: Path,
    *,
    stream_early_send_enabled: bool = False,
) -> Tuple[BridgeCoordinator, FakeIlinkClient, FakeMuse]:
    settings = make_settings(tmp_path)
    settings.ensure_directories()
    ilink = FakeIlinkClient()
    muse = FakeMuse()
    inbox = DurableInbox(settings.queue_dir)
    contexts = ContextStore(settings.wechat_dir / "contexts.json")
    router = make_router(
        tmp_path,
        stream_early_send_enabled=stream_early_send_enabled,
    )

    class FakeConverter:
        async def convert(self, *args: Any, **kwargs: Any) -> ConvertedMessage:
            return ConvertedMessage(text="converted", images=())

    coordinator = BridgeCoordinator(
        settings=settings,
        ilink=ilink,  # type: ignore[arg-type]
        muse=muse,  # type: ignore[arg-type]
        inbox=inbox,
        contexts=contexts,
        converter=FakeConverter(),  # type: ignore[arg-type]
        router=router,
        typing=TypingManager(
            ilink=ilink,  # type: ignore[arg-type]
            interval_s=10,
            idle_timeout_s=600,
            session_id="session-fixed",
            seen_store=JsonRecordStore(
                tmp_path / "typing_seen.json", max_items=5000
            ),
        ),
        quote_cache=JsonRecordStore(tmp_path / "quotes.json", max_items=20),
    )
    return coordinator, ilink, muse


class QueueTestMuse:
    def __init__(self, *, connected: bool = True, send_error: Optional[Exception] = None) -> None:
        self.connected = connected
        self.status = "connected" if connected else "disconnected"
        self.vm_id_current = "vm-test"
        self.device_id_current = "gadget-abcdef"
        self.send_error = send_error
        self.sent: List[Tuple[str, Tuple[MuseImage, ...]]] = []
        self._ready = asyncio.Event()
        if connected:
            self._ready.set()

    async def wait_connected(self) -> None:
        await self._ready.wait()

    async def send_message(self, text: str, images: Sequence[MuseImage] = ()) -> Any:
        self.connected = False
        self._ready.clear()
        self.sent.append((text, tuple(images)))
        if self.send_error is not None:
            raise self.send_error
        return type("Ack", (), {"message_id": "ack"})()


def make_queue_coordinator(
    tmp_path: Path,
    muse: Any,
    *,
    delivered_seen: Optional[SeenStore] = None,
) -> Tuple[BridgeCoordinator, FakeIlinkClient, DurableInbox, List[str]]:
    settings = make_settings(tmp_path)
    settings.ensure_directories()
    ilink = FakeIlinkClient()
    inbox = DurableInbox(settings.queue_dir)
    contexts = ContextStore(settings.wechat_dir / "contexts.json")
    router = make_router(tmp_path)
    converted_calls: List[str] = []

    class FakeConverter:
        async def convert(
            self,
            message: Mapping[str, Any],
            **kwargs: Any,
        ) -> ConvertedMessage:
            text = str(message["item_list"][0]["text_item"]["text"])
            converted_calls.append(text)
            return ConvertedMessage(text=text, images=())

    coordinator = BridgeCoordinator(
        settings=settings,
        ilink=ilink,  # type: ignore[arg-type]
        muse=muse,
        inbox=inbox,
        contexts=contexts,
        converter=FakeConverter(),  # type: ignore[arg-type]
        router=router,
        typing=TypingManager(
            ilink=ilink,  # type: ignore[arg-type]
            interval_s=10,
            idle_timeout_s=600,
            session_id="session-fixed",
            seen_store=JsonRecordStore(
                tmp_path / "typing_seen.json", max_items=5000
            ),
        ),
        quote_cache=JsonRecordStore(tmp_path / "quotes.json", max_items=20),
        delivered_seen=delivered_seen,
    )
    return coordinator, ilink, inbox, converted_calls


@pytest.mark.asyncio
async def test_inbox_worker_keeps_message_while_muse_disconnected(tmp_path: Path) -> None:
    muse = QueueTestMuse(connected=False)
    coordinator, _, inbox, converted_calls = make_queue_coordinator(tmp_path, muse)
    inbox.enqueue(
        {
            "message_id": "m-disconnected",
            "from_user_id": "owner",
            "item_list": [{"type": 1, "text_item": {"text": "queued"}}],
        },
        "owner",
    )
    stop = asyncio.Event()
    worker = asyncio.create_task(coordinator.inbox_worker(stop))
    await asyncio.sleep(0.05)
    assert inbox.counts()["pending"] == 1
    assert converted_calls == []
    assert muse.sent == []
    stop.set()
    worker.cancel()
    await asyncio.gather(worker, return_exceptions=True)


@pytest.mark.asyncio
async def test_send_uncertain_is_never_retried(tmp_path: Path) -> None:
    from wechat_muse_bridge.muse_client import MuseSendUncertain

    muse = QueueTestMuse(connected=True, send_error=MuseSendUncertain("unknown"))
    coordinator, _, inbox, _ = make_queue_coordinator(tmp_path, muse)
    inbox.enqueue(
        {
            "message_id": "m-uncertain",
            "from_user_id": "owner",
            "item_list": [{"type": 1, "text_item": {"text": "execute once"}}],
        },
        "owner",
    )
    stop = asyncio.Event()
    worker = asyncio.create_task(coordinator.inbox_worker(stop))
    for _ in range(100):
        if inbox.counts()["ambiguous"] == 1:
            break
        await asyncio.sleep(0.01)
    assert inbox.counts() == {"pending": 0, "ambiguous": 1}
    assert len(muse.sent) == 1
    again, _ = inbox.enqueue(
        {
            "message_id": "m-uncertain",
            "from_user_id": "owner",
            "item_list": [{"type": 1, "text_item": {"text": "execute once"}}],
        },
        "owner",
    )
    assert again is False
    notice = await asyncio.wait_for(coordinator.outbound_queue.get(), timeout=1)
    assert notice is not None
    assert "不会自动重发" in notice.actions[0].text
    muse.connected = True
    await asyncio.sleep(0.05)
    assert len(muse.sent) == 1
    stop.set()
    worker.cancel()
    await asyncio.gather(worker, return_exceptions=True)


@pytest.mark.asyncio
async def test_inbound_delivery_idempotency_survives_restart_and_replay(
    tmp_path: Path,
) -> None:
    delivered_path = tmp_path / "inbound_delivered.json"
    message = {
        "message_id": "m-delivered-once",
        "from_user_id": "owner",
        "item_list": [{"type": 1, "text_item": {"text": "deliver once"}}],
    }
    first_muse = QueueTestMuse(connected=True)
    first, _, first_inbox, _ = make_queue_coordinator(
        tmp_path,
        first_muse,
        delivered_seen=SeenStore(delivered_path, limit=100),
    )
    first_inbox.enqueue(message, "owner")
    stop = asyncio.Event()
    worker = asyncio.create_task(first.inbox_worker(stop))
    for _ in range(100):
        if first_inbox.counts()["pending"] == 0:
            break
        await asyncio.sleep(0.01)
    stop.set()
    worker.cancel()
    await asyncio.gather(worker, return_exceptions=True)
    assert first_muse.sent == [("deliver once", ())]

    restarted_muse = QueueTestMuse(connected=True)
    restarted, _, restarted_inbox, _ = make_queue_coordinator(
        tmp_path,
        restarted_muse,
        delivered_seen=SeenStore(delivered_path, limit=100),
    )
    added, _ = restarted_inbox.enqueue(message, "owner")
    assert added is True
    stop = asyncio.Event()
    worker = asyncio.create_task(restarted.inbox_worker(stop))
    for _ in range(100):
        if restarted_inbox.counts()["pending"] == 0:
            break
        await asyncio.sleep(0.01)
    assert restarted_muse.sent == []
    assert restarted_inbox.counts()["pending"] == 0
    stop.set()
    worker.cancel()
    await asyncio.gather(worker, return_exceptions=True)


@pytest.mark.asyncio
async def test_inbound_ack_is_not_retried_if_delivered_state_cannot_persist(
    tmp_path: Path,
) -> None:
    class FailingSeenStore(SeenStore):
        def save(self) -> None:
            raise OSError("fixture disk failure")

    muse = QueueTestMuse(connected=True)
    coordinator, _, inbox, _ = make_queue_coordinator(
        tmp_path,
        muse,
        delivered_seen=FailingSeenStore(tmp_path / "delivered.json", limit=100),
    )
    inbox.enqueue(
        {
            "message_id": "m-ack-persist-fails",
            "from_user_id": "owner",
            "item_list": [{"type": 1, "text_item": {"text": "at most once"}}],
        },
        "owner",
    )
    stop = asyncio.Event()
    worker = asyncio.create_task(coordinator.inbox_worker(stop))
    try:
        for _ in range(100):
            if inbox.counts()["ambiguous"] == 1:
                break
            await asyncio.sleep(0.01)
        assert inbox.counts() == {"pending": 0, "ambiguous": 1}
        assert muse.sent == [("at most once", ())]
        await asyncio.sleep(0.05)
        assert muse.sent == [("at most once", ())]
    finally:
        stop.set()
        worker.cancel()
        await asyncio.gather(worker, return_exceptions=True)


@pytest.mark.asyncio
async def test_outbound_worker_survives_unexpected_batch_error(
    tmp_path: Path,
) -> None:
    coordinator, _, _ = make_coordinator(tmp_path)
    calls: List[str] = []

    async def flaky_send(batch: ReplyBatch) -> bool:
        calls.append(batch.source_id)
        if len(calls) == 1:
            raise OSError("fixture disk failure")
        return True

    coordinator._send_batch = flaky_send  # type: ignore[method-assign]
    coordinator.router.outbound_seen.put(
        "assistant:first",
        {"state": "claimed"},
    )
    worker = asyncio.create_task(coordinator.outbound_worker())
    try:
        await coordinator.outbound_queue.put(
            ReplyBatch(
                owner_id="owner",
                actions=(OutboundAction(text="first"),),
                source_id="first",
            )
        )
        await coordinator.outbound_queue.put(
            ReplyBatch(
                owner_id="owner",
                actions=(OutboundAction(text="second"),),
                source_id="second",
            )
        )
        await asyncio.wait_for(coordinator.outbound_queue.join(), timeout=1.0)
        await coordinator.outbound_queue.put(None)
        await asyncio.wait_for(worker, timeout=1.0)
        assert calls == ["first", "second"]
        failed_record = coordinator.router.outbound_seen.get("assistant:first")
        assert isinstance(failed_record, dict)
        assert failed_record["state"] == "ambiguous"
        assert failed_record["reason"] == "outbound_worker_exception"
    finally:
        if not worker.done():
            worker.cancel()
            await asyncio.gather(worker, return_exceptions=True)


@pytest.mark.asyncio
async def test_queued_option_number_sends_selected_text(tmp_path: Path) -> None:
    muse = QueueTestMuse(connected=True)
    coordinator, _, inbox, _ = make_queue_coordinator(tmp_path, muse)
    coordinator.router.selection_store.put(
        "active",
        {"owner_id": "owner", "choices": ["第一项", "第二项"]},
    )
    inbox.enqueue(
        {
            "message_id": "m-choice",
            "from_user_id": "owner",
            "item_list": [{"type": 1, "text_item": {"text": "2"}}],
        },
        "owner",
    )
    stop = asyncio.Event()
    worker = asyncio.create_task(coordinator.inbox_worker(stop))
    for _ in range(100):
        if inbox.counts()["pending"] == 0:
            break
        await asyncio.sleep(0.01)
    assert muse.sent == [("第二项", ())]
    assert coordinator.router.active_choices("owner") == ()
    cached = coordinator.quote_cache.get("m-choice")
    assert isinstance(cached, dict) and cached["body"] == "2"
    stop.set()
    worker.cancel()
    await asyncio.gather(worker, return_exceptions=True)


@pytest.mark.asyncio
async def test_text_chain_mock_widget_reply_then_numeric_selection(tmp_path: Path) -> None:
    muse = QueueTestMuse(connected=True)
    coordinator, ilink, inbox, _ = make_queue_coordinator(tmp_path, muse)
    stop = asyncio.Event()
    inbox_worker = asyncio.create_task(coordinator.inbox_worker(stop))
    outbound_worker = asyncio.create_task(coordinator.outbound_worker())

    inbox.enqueue(
        {
            "message_id": "m-first",
            "from_user_id": "owner",
            "item_list": [{"type": 1, "text_item": {"text": "开始"}}],
        },
        "owner",
    )
    for _ in range(100):
        if muse.sent:
            break
        await asyncio.sleep(0.01)
    assert muse.sent == [("开始", ())]

    await coordinator.handle_muse_event(
        {
            "event": "delta.text_append",
            "payload": {
                "message_id": "assistant-choice",
                "session_id": "session-fixed",
                "text": "请选择\n[[hatch_widget:pick]]",
            },
            "raw": {},
        }
    )
    await coordinator.handle_muse_event(
        {
            "event": "message.assistant",
            "payload": {
                "message_id": "assistant-choice",
                "session_id": "session-fixed",
                "display_text": "请选择\n[[hatch_widget:pick]]",
                "widgets": [
                    {
                        "kind": "option",
                        "widget_id": "pick",
                        "data": {"options": ["第一项", "第二项"]},
                    }
                ],
            },
            "raw": {},
        }
    )
    for _ in range(100):
        if coordinator.router.active_choices("owner"):
            break
        await asyncio.sleep(0.01)
    assert coordinator.router.active_choices("owner") == ("第一项", "第二项")
    assert any("① 第一项" in text for _, text, _, _ in ilink.texts)

    muse.connected = True
    muse._ready.set()
    inbox.enqueue(
        {
            "message_id": "m-second",
            "from_user_id": "owner",
            "item_list": [{"type": 1, "text_item": {"text": "2"}}],
        },
        "owner",
    )
    for _ in range(100):
        if len(muse.sent) >= 2:
            break
        await asyncio.sleep(0.01)
    assert muse.sent[-1] == ("第二项", ())
    assert coordinator.router.active_choices("owner") == ()

    stop.set()
    inbox_worker.cancel()
    await coordinator.outbound_queue.put(None)
    await asyncio.gather(inbox_worker, outbound_worker, return_exceptions=True)


@pytest.mark.asyncio
async def test_proactive_push_requires_context_and_never_falls_back(tmp_path: Path) -> None:
    coordinator, ilink, _ = make_coordinator(tmp_path)
    with pytest.raises(ContextTokenError) as missing:
        await coordinator.proactive_push(text="reminder")
    assert missing.value.reason == "context_token_missing"
    assert ilink.texts == []
    coordinator.contexts.set_context("owner", "ctx")
    allowed = tmp_path / "files" / "reminder.txt"
    allowed.write_text("reminder", encoding="utf-8")
    result = await coordinator.proactive_push(
        text="hello",
        file_path=str(allowed),
    )
    assert result == {"ok": True, "parts": 2}
    assert ilink.texts == [("owner", "hello", "ctx", True)]
    assert ilink.media[0][0:3] == ("owner", allowed.resolve(), "auto")


@pytest.mark.asyncio
async def test_proactive_push_resolves_relative_files_with_auto_kind(
    tmp_path: Path,
) -> None:
    coordinator, ilink, _ = make_coordinator(tmp_path)
    coordinator.contexts.set_context("owner", "ctx")
    files_dir = tmp_path / "files"
    names = ("photo.png", "clip.mp4", "song.mp3")
    for name in names:
        (files_dir / name).write_bytes(b"push-media")

    for name in names:
        result = await coordinator.proactive_push(
            file_path=name,
            media_kind="auto",
        )
        assert result == {"ok": True, "parts": 1}

    assert [(path.name, media_kind) for _, path, media_kind, _, _ in ilink.media] == [
        ("photo.png", "auto"),
        ("clip.mp4", "auto"),
        ("song.mp3", "auto"),
    ]
    assert all(path.parent == files_dir.resolve() for _, path, _, _, _ in ilink.media)


@pytest.mark.asyncio
async def test_push_server_health_and_context_errors(tmp_path: Path) -> None:
    async def push_handler(**kwargs: Any) -> Mapping[str, Any]:
        if kwargs.get("text") == "missing":
            raise ContextTokenError("context_token_expired_or_rejected")
        return {"ok": True, "parts": 1}

    server = PushServer(
        host="127.0.0.1",
        port=0,
        health_handler=lambda: {"ok": True, "test": "yes"},
        push_handler=push_handler,
    )
    await server.start()
    assert server.port is not None
    async with httpx.AsyncClient() as client:
        health = await client.get(f"http://127.0.0.1:{server.port}/health")
        assert health.status_code == 200 and health.json()["test"] == "yes"
        ok = await client.post(
            f"http://127.0.0.1:{server.port}/push",
            json={"text": "hello"},
        )
        assert ok.status_code == 200 and ok.json() == {"ok": True, "parts": 1}
        expired = await client.post(
            f"http://127.0.0.1:{server.port}/push",
            json={"text": "missing"},
        )
        assert expired.status_code == 409
        assert expired.json()["error"] == "context_token_expired_or_rejected"
        empty = await client.post(
            f"http://127.0.0.1:{server.port}/push",
            json={},
        )
        assert empty.status_code == 400
    await server.stop()


@pytest.mark.asyncio
async def test_public_url_validator_and_loopback_binding_are_strict() -> None:
    with pytest.raises(MediaError):
        await validate_public_https_url("http://example.com/file")
    with pytest.raises(MediaError):
        await validate_public_https_url("https://127.0.0.1/file")
    with pytest.raises(ValueError):
        PushServer(
            host="0.0.0.0",
            port=0,
            health_handler=lambda: {},
            push_handler=lambda **kwargs: _identity_async({}),
        )


def test_health_snapshot_reports_web_backend_degraded(tmp_path: Path) -> None:
    coordinator, _, muse = make_coordinator(tmp_path)
    coordinator.router.outbound_seen.put(
        "assistant:ambiguous",
        {"state": "ambiguous"},
    )
    muse.connected = True
    muse.status = "connected"
    muse.vm_id_current = "vm-test"
    muse.health = lambda: {  # type: ignore[attr-defined]
        "muse_backend": "web",
        "muse_backend_degraded": True,
        "muse_auth_state": "expired",
        "muse_web_last_keepalive_at": None,
        "muse_web_retry_delay_s": 30.0,
        "muse_last_failure_stage": "connect",
        "muse_last_failure_status": 502,
        "muse_next_retry_s": 8.0,
    }
    snapshot = coordinator.health_snapshot()
    assert snapshot["ok"] is True
    assert snapshot["degraded"] is True
    assert snapshot["muse_backend"] == "web"
    assert snapshot["muse_auth_state"] == "expired"
    assert snapshot["muse_web_retry_delay_s"] == 30.0
    assert snapshot["muse_last_failure_stage"] == "connect"
    assert snapshot["muse_last_failure_status"] == 502
    assert snapshot["muse_next_retry_s"] == 8.0
    assert snapshot["queue_pending"] == 0
    assert snapshot["queue_pending_limit"] == 2000
    assert snapshot["queue_pending_remaining"] == 2000
    assert snapshot["queue_backpressure"] is False
    assert snapshot["queue_ambiguous_limit"] == 2000
    assert snapshot["outbound_queue_limit"] == 2000
    assert snapshot["outbound_ambiguous"] == 1
    assert snapshot["outbound_in_flight"] == 0
    assert snapshot["outbound_seen_limit"] == 100


def test_health_snapshot_reports_dual_media_fallback_degraded_separately(
    tmp_path: Path,
) -> None:
    coordinator, _, muse = make_coordinator(tmp_path)
    muse.connected = True
    muse.status = "connected"
    muse.vm_id_current = "vm-test"
    muse.health = lambda: {  # type: ignore[attr-defined]
        "muse_backend": "gadget",
        "muse_backend_degraded": False,
        "muse_auth_state": "paired",
        "muse_media_fallback": "web",
        "muse_media_fallback_degraded": True,
        "muse_media_fallback_auth_state": "expired",
        "muse_media_fallback_last_keepalive_at": None,
        "muse_media_fallback_retry_delay_s": 60.0,
        "muse_chat_primary_status": "disconnected",
        "muse_chat_primary_last_failure_stage": "connect",
        "muse_chat_primary_last_failure_status": 502,
        "muse_chat_primary_next_retry_s": 4.0,
        "muse_chat_fallback_status": "disconnected",
        "muse_chat_fallback_last_failure_stage": "subscribe",
        "muse_chat_fallback_last_failure_status": 502,
        "muse_chat_fallback_next_retry_s": 8.0,
    }
    snapshot = coordinator.health_snapshot()
    assert snapshot["ok"] is True
    assert snapshot["degraded"] is True
    assert snapshot["muse_backend"] == "gadget"
    assert snapshot["muse_backend_degraded"] is False
    assert snapshot["muse_media_fallback"] == "web"
    assert snapshot["muse_media_fallback_degraded"] is True
    assert snapshot["muse_media_fallback_auth_state"] == "expired"
    assert snapshot["muse_media_fallback_retry_delay_s"] == 60.0
    assert snapshot["muse_chat_primary_last_failure_status"] == 502
    assert snapshot["muse_chat_fallback_last_failure_stage"] == "subscribe"
    assert snapshot["muse_chat_fallback_next_retry_s"] == 8.0

