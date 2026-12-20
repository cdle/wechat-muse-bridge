from __future__ import annotations

import asyncio
import json
import logging
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

import pytest

from wechat_muse_bridge.dual_client import DualMuseClient
from wechat_muse_bridge.mcp_batches import (
    McpBatchService,
    McpBatchStore,
)
from wechat_muse_bridge.mcp_delivery import (
    McpDeliveryService,
    McpDeliveryStore,
    McpIdempotencyConflict,
)
from wechat_muse_bridge.muse_client import (
    MuseAck,
    MuseSendRejected,
    MuseSendUncertain,
)

BASE_TIME = 2_000_000_000.0
SESSION_ONE = "11111111-1111-4111-8111-111111111111"
SESSION_TWO = "22222222-2222-4222-8222-222222222222"


class FakeClock:
    def __init__(self, value: float = BASE_TIME) -> None:
        self.value = value

    def __call__(self) -> float:
        return self.value

    def advance(self, seconds: float) -> None:
        self.value += seconds


class FakeMuse:
    def __init__(self, channel: str = "gadget") -> None:
        self.connected = True
        self.channel = channel
        self.calls: List[Dict[str, str]] = []
        self.errors: List[BaseException] = []

    async def send_message_to_session(
        self,
        session_id: str,
        text: str,
    ) -> MuseAck:
        self.calls.append({"session_id": session_id, "text": text})
        if self.errors:
            raise self.errors.pop(0)
        return MuseAck(
            message_id=f"ack-{len(self.calls)}",
            session_id=session_id,
            raw={},
            channel=self.channel,
        )


class DualEndpoint:
    def __init__(self, name: str) -> None:
        self.backend_name = name
        self.session_id = SESSION_ONE
        self.connected = True
        self.status = "connected"
        self.sent: List[Dict[str, str]] = []
        self.errors: List[BaseException] = []

    async def send_message(
        self,
        text: str,
        images: Any = (),
        *,
        session_id: Optional[str] = None,
    ) -> MuseAck:
        del images
        target = session_id or SESSION_ONE
        self.sent.append({"session_id": target, "text": text})
        if self.errors:
            raise self.errors.pop(0)
        return MuseAck(
            message_id=f"ack-{self.backend_name}-{len(self.sent)}",
            session_id=target,
            raw={},
        )

    def stop(self) -> None:
        return None

    async def close(self) -> None:
        return None


def make_stack(
    root: Path,
    clock: Callable[[], float],
    muse: Any,
    *,
    max_messages: int = 50,
    max_chars: int = 32000,
) -> tuple[McpDeliveryService, McpBatchService]:
    delivery_store = McpDeliveryStore(
        root / "mcp" / "deliveries",
        max_records=100,
        terminal_ttl_s=3600,
    )
    delivery = McpDeliveryService(
        muse=muse,
        store=delivery_store,
        request_timeout_s=1.0,
        max_attempts=5,
        retry_base_s=0.01,
        retry_max_s=0.02,
        offline_retry_s=0.01,
        clock=clock,
    )
    batch_store = McpBatchStore(
        root / "mcp" / "batches",
        max_records=100,
        terminal_ttl_s=3600,
    )
    batches = McpBatchService(
        delivery=delivery,
        store=batch_store,
        max_messages=max_messages,
        max_chars=max_chars,
        request_timeout_s=1.0,
        retry_base_s=0.01,
        retry_max_s=0.02,
        clock=clock,
    )
    return delivery, batches


async def _wait_for(
    predicate: Callable[[], bool],
    *,
    timeout: float = 2.0,
) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() >= deadline:
            raise AssertionError("condition did not become true in time")
        await asyncio.sleep(0.005)


@pytest.mark.asyncio
async def test_batch_quiet_timer_resets_and_merges_in_arrival_order(
    tmp_path: Path,
) -> None:
    clock = FakeClock()
    muse = FakeMuse()
    delivery, batches = make_stack(tmp_path, clock, muse)
    await delivery.start()
    await batches.start()
    try:
        first = await batches.submit_batched(
            text="first",
            session_id=SESSION_ONE,
            idempotency_key="msg-1",
            batch_quiet_seconds=180,
            batch_key="",
            batch_max_wait_seconds=None,
        )
        assert first["status"] == "batched"
        assert first["message_count"] == 1
        assert first["expected_flush_at"] == BASE_TIME + 180
        assert muse.calls == []

        clock.advance(120)
        second = await batches.submit_batched(
            text="second",
            session_id=SESSION_ONE,
            idempotency_key="msg-2",
            batch_quiet_seconds=180,
            batch_key="",
            batch_max_wait_seconds=None,
        )
        assert second["batch_id"] == first["batch_id"]
        assert second["message_count"] == 2
        assert second["expected_flush_at"] == BASE_TIME + 300

        clock.advance(150)
        await batches.wake()
        await asyncio.sleep(0.02)
        assert muse.calls == []

        clock.advance(31)
        await batches.wake()
        await _wait_for(lambda: len(muse.calls) == 1)
        assert muse.calls[0] == {
            "session_id": SESSION_ONE,
            "text": "first\n\nsecond",
        }

        files = list((tmp_path / "mcp" / "batches").glob("*.json"))
        assert len(files) == 1
        stored = json.loads(files[0].read_text(encoding="utf-8"))
        assert stored["state"] == "closed"
        assert all("text" not in message for message in stored["messages"])
    finally:
        await batches.stop()
        await delivery.stop()


@pytest.mark.asyncio
async def test_batch_max_wait_triggers_from_first_message(
    tmp_path: Path,
) -> None:
    clock = FakeClock()
    muse = FakeMuse()
    delivery, batches = make_stack(tmp_path, clock, muse)
    await delivery.start()
    await batches.start()
    try:
        first = await batches.submit_batched(
            text="one",
            session_id=SESSION_ONE,
            idempotency_key=None,
            batch_quiet_seconds=180,
            batch_key="",
            batch_max_wait_seconds=5,
        )
        clock.advance(3)
        second = await batches.submit_batched(
            text="two",
            session_id=SESSION_ONE,
            idempotency_key=None,
            batch_quiet_seconds=180,
            batch_key="",
            batch_max_wait_seconds=500,
        )
        assert second["batch_id"] == first["batch_id"]
        assert second["max_wait_deadline"] == BASE_TIME + 5
        assert second["expected_flush_at"] == BASE_TIME + 5

        clock.advance(1)
        await batches.wake()
        await asyncio.sleep(0.02)
        assert muse.calls == []
        clock.advance(1)
        await batches.wake()
        await _wait_for(lambda: len(muse.calls) == 1)
        assert muse.calls[0]["text"] == "one\n\ntwo"
    finally:
        await batches.stop()
        await delivery.stop()


@pytest.mark.asyncio
async def test_batches_are_isolated_by_session_and_batch_key(
    tmp_path: Path,
) -> None:
    clock = FakeClock()
    muse = FakeMuse()
    delivery, batches = make_stack(tmp_path, clock, muse)
    await delivery.start()
    await batches.start()
    try:
        first = await batches.submit_batched(
            text="session-one-default",
            session_id=SESSION_ONE,
            idempotency_key=None,
            batch_quiet_seconds=5,
            batch_key="",
            batch_max_wait_seconds=None,
        )
        await batches.submit_batched(
            text="session-one-other",
            session_id=SESSION_ONE,
            idempotency_key=None,
            batch_quiet_seconds=10,
            batch_key="other",
            batch_max_wait_seconds=None,
        )
        await batches.submit_batched(
            text="session-two-default",
            session_id=SESSION_TWO,
            idempotency_key=None,
            batch_quiet_seconds=10,
            batch_key="",
            batch_max_wait_seconds=None,
        )
        assert first["message_count"] == 1

        clock.advance(5)
        await batches.wake()
        await _wait_for(lambda: len(muse.calls) == 1)
        assert muse.calls[0]["text"] == "session-one-default"

        clock.advance(5)
        await batches.wake()
        await _wait_for(lambda: len(muse.calls) == 3)
        remaining = {
            (call["session_id"], call["text"])
            for call in muse.calls[1:]
        }
        assert remaining == {
            (SESSION_ONE, "session-one-other"),
            (SESSION_TWO, "session-two-default"),
        }
    finally:
        await batches.stop()
        await delivery.stop()


@pytest.mark.asyncio
async def test_zero_window_merges_pending_and_current_before_sending(
    tmp_path: Path,
) -> None:
    clock = FakeClock()
    muse = FakeMuse()
    delivery, batches = make_stack(tmp_path, clock, muse)
    await delivery.start()
    await batches.start()
    try:
        pending = await batches.submit_batched(
            text="pending batch",
            session_id=SESSION_ONE,
            idempotency_key="pending-key",
            batch_quiet_seconds=180,
            batch_key="",
            batch_max_wait_seconds=None,
        )
        immediate = await batches.submit_immediate(
            text="immediate message",
            session_id=SESSION_ONE,
            idempotency_key="immediate-key",
            batch_key="",
        )
        assert immediate["status"] == "delivered"
        assert immediate["flushed_batch_id"] == pending["batch_id"]
        assert immediate["quiet_seconds"] == 0
        assert immediate["message_count"] == 2
        assert [call["text"] for call in muse.calls] == [
            "pending batch\n\nimmediate message",
        ]

        other = await batches.submit_batched(
            text="other batch stays pending",
            session_id=SESSION_ONE,
            idempotency_key="other-key",
            batch_quiet_seconds=180,
            batch_key="other",
            batch_max_wait_seconds=None,
        )
        await batches.submit_immediate(
            text="second immediate",
            session_id=SESSION_ONE,
            idempotency_key="immediate-key-2",
            batch_key="",
        )
        assert [call["text"] for call in muse.calls] == [
            "pending batch\n\nimmediate message",
            "second immediate",
        ]
        assert batches.stats()["mcp_batches_pending"] == 1
        assert other["batch_state"] == "open"
    finally:
        await batches.stop()
        await delivery.stop()


@pytest.mark.asyncio
async def test_explicit_flush_and_empty_flush(tmp_path: Path) -> None:
    clock = FakeClock()
    muse = FakeMuse()
    delivery, batches = make_stack(tmp_path, clock, muse)
    await delivery.start()
    await batches.start()
    try:
        await batches.submit_batched(
            text="alpha",
            session_id=SESSION_ONE,
            idempotency_key=None,
            batch_quiet_seconds=180,
            batch_key="",
            batch_max_wait_seconds=None,
        )
        await batches.submit_batched(
            text="beta",
            session_id=SESSION_ONE,
            idempotency_key=None,
            batch_quiet_seconds=180,
            batch_key="",
            batch_max_wait_seconds=None,
        )
        flushed = await batches.flush(
            session_id=SESSION_ONE,
            batch_key="",
        )
        assert flushed["status"] == "delivered"
        assert flushed["flushed"] is True
        assert flushed["message_count"] == 2
        assert flushed["total_chars"] == len("alpha\n\nbeta")
        assert muse.calls[0]["text"] == "alpha\n\nbeta"

        empty = await batches.flush(
            session_id=SESSION_ONE,
            batch_key="",
        )
        assert empty["status"] == "empty"
        assert empty["flushed"] is False
        assert empty["batch_id"] is None
        assert len(muse.calls) == 1
    finally:
        await batches.stop()
        await delivery.stop()


@pytest.mark.asyncio
async def test_set_batch_window_smaller_flushes_expired_batch(
    tmp_path: Path,
) -> None:
    clock = FakeClock()
    muse = FakeMuse()
    delivery, batches = make_stack(tmp_path, clock, muse)
    await delivery.start()
    await batches.start()
    try:
        await batches.submit_batched(
            text="waiting message",
            session_id=SESSION_ONE,
            idempotency_key=None,
            batch_quiet_seconds=180,
            batch_key="",
            batch_max_wait_seconds=None,
        )
        clock.advance(100)
        result = await batches.set_batch_window(
            session_id=SESSION_ONE,
            batch_key="",
            quiet_seconds=30,
        )
        assert result["status"] == "delivered"
        assert result["quiet_seconds"] == 30
        assert result["message_count"] == 1
        assert result["expected_flush_at"] == BASE_TIME + 30
        assert result["flushed"] is True
        assert [call["text"] for call in muse.calls] == ["waiting message"]
    finally:
        await batches.stop()
        await delivery.stop()


@pytest.mark.asyncio
async def test_set_batch_window_larger_extends_but_respects_max_wait(
    tmp_path: Path,
) -> None:
    clock = FakeClock()
    muse = FakeMuse()
    delivery, batches = make_stack(tmp_path, clock, muse)
    await delivery.start()
    await batches.start()
    try:
        await batches.submit_batched(
            text="extended message",
            session_id=SESSION_ONE,
            idempotency_key=None,
            batch_quiet_seconds=30,
            batch_key="",
            batch_max_wait_seconds=45,
        )
        clock.advance(10)
        result = await batches.set_batch_window(
            session_id=SESSION_ONE,
            batch_key="",
            quiet_seconds=60,
        )
        assert result["status"] == "configured"
        assert result["quiet_seconds"] == 60
        assert result["expected_flush_at"] == BASE_TIME + 45
        assert result["max_wait_deadline"] == BASE_TIME + 45

        clock.advance(34)
        await batches.wake()
        await asyncio.sleep(0.02)
        assert muse.calls == []
        clock.advance(1)
        await batches.wake()
        await _wait_for(lambda: len(muse.calls) == 1)
        assert muse.calls[0]["text"] == "extended message"
    finally:
        await batches.stop()
        await delivery.stop()


@pytest.mark.asyncio
async def test_set_batch_window_shorter_future_and_longer_extend_deadline(
    tmp_path: Path,
) -> None:
    clock = FakeClock()
    muse = FakeMuse()
    delivery, batches = make_stack(tmp_path, clock, muse)
    await delivery.start()
    await batches.start()
    try:
        await batches.submit_batched(
            text="adjustable message",
            session_id=SESSION_ONE,
            idempotency_key=None,
            batch_quiet_seconds=180,
            batch_key="",
            batch_max_wait_seconds=600,
        )
        clock.advance(20)
        shortened = await batches.set_batch_window(
            session_id=SESSION_ONE,
            batch_key="",
            quiet_seconds=120,
        )
        assert shortened["status"] == "configured"
        assert shortened["quiet_seconds"] == 120
        assert shortened["expected_flush_at"] == BASE_TIME + 120
        assert shortened["flushed"] is False

        extended = await batches.set_batch_window(
            session_id=SESSION_ONE,
            batch_key="",
            quiet_seconds=200,
        )
        assert extended["status"] == "configured"
        assert extended["quiet_seconds"] == 200
        assert extended["expected_flush_at"] == BASE_TIME + 200
        assert extended["flushed"] is False

        clock.advance(179)
        await batches.wake()
        await asyncio.sleep(0.02)
        assert muse.calls == []
        clock.advance(1)
        await batches.wake()
        await _wait_for(lambda: len(muse.calls) == 1)
        assert muse.calls[0]["text"] == "adjustable message"
    finally:
        await batches.stop()
        await delivery.stop()


@pytest.mark.asyncio
async def test_send_message_zero_merges_accumulated_and_current_once(
    tmp_path: Path,
) -> None:
    clock = FakeClock()
    muse = FakeMuse()
    delivery, batches = make_stack(tmp_path, clock, muse)
    await delivery.start()
    await batches.start()
    try:
        await batches.submit_batched(
            text="one",
            session_id=SESSION_ONE,
            idempotency_key="one",
            batch_quiet_seconds=180,
            batch_key="",
            batch_max_wait_seconds=None,
        )
        await batches.submit_batched(
            text="two",
            session_id=SESSION_ONE,
            idempotency_key="two",
            batch_quiet_seconds=180,
            batch_key="",
            batch_max_wait_seconds=None,
        )
        result = await batches.submit_message(
            text="three",
            session_id=SESSION_ONE,
            idempotency_key="three",
            batch_quiet_seconds=0,
            batch_key="",
            batch_max_wait_seconds=None,
        )
        assert result["status"] == "delivered"
        assert result["quiet_seconds"] == 0
        assert result["message_count"] == 3
        assert result["flushed"] is True
        assert [call["text"] for call in muse.calls] == [
            "one\n\ntwo\n\nthree"
        ]
        assert batches.stats()["mcp_batches_pending"] == 0
    finally:
        await batches.stop()
        await delivery.stop()


@pytest.mark.asyncio
async def test_send_message_updates_persistent_group_window_in_place(
    tmp_path: Path,
) -> None:
    clock = FakeClock()
    muse = FakeMuse()
    delivery, batches = make_stack(tmp_path, clock, muse)
    await delivery.start()
    await batches.start()
    try:
        first = await batches.submit_message(
            text="first message",
            session_id=SESSION_ONE,
            idempotency_key="window-update-1",
            batch_quiet_seconds=180,
            batch_key="",
            batch_max_wait_seconds=None,
        )
        assert first["status"] == "batched"
        clock.advance(20)
        shortened = await batches.submit_message(
            text="second message",
            session_id=SESSION_ONE,
            idempotency_key="window-update-2",
            batch_quiet_seconds=60,
            batch_key="",
            batch_max_wait_seconds=None,
        )
        assert shortened["batch_id"] == first["batch_id"]
        assert shortened["status"] == "batched"
        assert shortened["quiet_seconds"] == 60
        assert shortened["message_count"] == 2
        assert shortened["expected_flush_at"] == clock() + 60

        inherited = await batches.submit_message(
            text="third message inherits the update",
            session_id=SESSION_ONE,
            idempotency_key="window-update-3",
            batch_quiet_seconds=None,
            batch_key="",
            batch_max_wait_seconds=None,
        )
        assert inherited["batch_id"] == first["batch_id"]
        assert inherited["quiet_seconds"] == 60
        assert inherited["message_count"] == 3
        assert muse.calls == []

        clock.advance(60)
        await batches.wake()
        await _wait_for(lambda: len(muse.calls) == 1)
        assert muse.calls[0]["text"] == (
            "first message\n\nsecond message\n\nthird message inherits the update"
        )
    finally:
        await batches.stop()
        await delivery.stop()


@pytest.mark.asyncio
async def test_set_batch_window_zero_flushes_only_accumulated(
    tmp_path: Path,
) -> None:
    clock = FakeClock()
    muse = FakeMuse()
    delivery, batches = make_stack(tmp_path, clock, muse)
    await delivery.start()
    await batches.start()
    try:
        for text in ("alpha", "beta"):
            await batches.submit_batched(
                text=text,
                session_id=SESSION_ONE,
                idempotency_key=text,
                batch_quiet_seconds=180,
                batch_key="",
                batch_max_wait_seconds=None,
            )
        result = await batches.set_batch_window(
            session_id=SESSION_ONE,
            batch_key="",
            quiet_seconds=0,
        )
        assert result["status"] == "delivered"
        assert result["quiet_seconds"] == 0
        assert result["message_count"] == 2
        assert result["flushed"] is True
        assert [call["text"] for call in muse.calls] == ["alpha\n\nbeta"]

        empty = await batches.set_batch_window(
            session_id=SESSION_ONE,
            batch_key="",
            quiet_seconds=0,
        )
        assert empty["status"] == "empty"
        assert empty["message_count"] == 0
        assert empty["expected_flush_at"] is None
    finally:
        await batches.stop()
        await delivery.stop()


@pytest.mark.asyncio
async def test_empty_group_setting_applies_to_next_message(
    tmp_path: Path,
) -> None:
    clock = FakeClock()
    muse = FakeMuse()
    delivery, batches = make_stack(tmp_path, clock, muse)
    await delivery.start()
    await batches.start()
    try:
        configured = await batches.set_batch_window(
            session_id=SESSION_ONE,
            batch_key="",
            quiet_seconds=60,
        )
        assert configured["status"] == "configured"
        assert configured["quiet_seconds"] == 60
        assert configured["message_count"] == 0
        assert configured["expected_flush_at"] is None

        queued = await batches.submit_message(
            text="next uses saved window",
            session_id=SESSION_ONE,
            idempotency_key=None,
            batch_quiet_seconds=None,
            batch_key="",
            batch_max_wait_seconds=None,
        )
        assert queued["status"] == "batched"
        assert queued["quiet_seconds"] == 60
        assert queued["message_count"] == 1
        assert queued["expected_flush_at"] == BASE_TIME + 60
        assert muse.calls == []
    finally:
        await batches.stop()
        await delivery.stop()


@pytest.mark.asyncio
async def test_window_persists_after_flush_and_zero_restores_immediate(
    tmp_path: Path,
) -> None:
    clock = FakeClock()
    muse = FakeMuse()
    delivery, batches = make_stack(tmp_path, clock, muse)
    await delivery.start()
    await batches.start()
    try:
        await batches.submit_batched(
            text="first batch",
            session_id=SESSION_ONE,
            idempotency_key=None,
            batch_quiet_seconds=30,
            batch_key="",
            batch_max_wait_seconds=None,
        )
        clock.advance(31)
        await batches.wake()
        await _wait_for(lambda: len(muse.calls) == 1)

        retained = await batches.submit_message(
            text="second batch uses retained window",
            session_id=SESSION_ONE,
            idempotency_key=None,
            batch_quiet_seconds=None,
            batch_key="",
            batch_max_wait_seconds=None,
        )
        assert retained["status"] == "batched"
        assert retained["quiet_seconds"] == 30
        assert retained["message_count"] == 1

        reset = await batches.set_batch_window(
            session_id=SESSION_ONE,
            batch_key="",
            quiet_seconds=0,
        )
        assert reset["status"] == "delivered"
        assert len(muse.calls) == 2

        immediate = await batches.submit_message(
            text="now immediate",
            session_id=SESSION_ONE,
            idempotency_key=None,
            batch_quiet_seconds=None,
            batch_key="",
            batch_max_wait_seconds=None,
        )
        assert immediate["status"] == "delivered"
        assert [call["text"] for call in muse.calls[-2:]] == [
            "second batch uses retained window",
            "now immediate",
        ]
    finally:
        await batches.stop()
        await delivery.stop()


@pytest.mark.asyncio
async def test_restart_restores_group_window_and_pending_batch(
    tmp_path: Path,
) -> None:
    clock = FakeClock()
    muse = FakeMuse()
    delivery, batches = make_stack(tmp_path, clock, muse)
    await delivery.start()
    await batches.start()
    try:
        await batches.set_batch_window(
            session_id=SESSION_ONE,
            batch_key="",
            quiet_seconds=60,
        )
        await batches.submit_message(
            text="persisted with configured window",
            session_id=SESSION_ONE,
            idempotency_key=None,
            batch_quiet_seconds=None,
            batch_key="",
            batch_max_wait_seconds=None,
        )
    finally:
        await batches.stop()
        await delivery.stop()

    clock_two = FakeClock(BASE_TIME + 61)
    muse_two = FakeMuse()
    delivery_two, batches_two = make_stack(
        tmp_path,
        clock_two,
        muse_two,
    )
    await delivery_two.start()
    await batches_two.start()
    try:
        await _wait_for(lambda: len(muse_two.calls) == 1)
        assert muse_two.calls[0]["text"] == "persisted with configured window"
        queued = await batches_two.submit_message(
            text="setting also persisted",
            session_id=SESSION_ONE,
            idempotency_key=None,
            batch_quiet_seconds=None,
            batch_key="",
            batch_max_wait_seconds=None,
        )
        assert queued["status"] == "batched"
        assert queued["quiet_seconds"] == 60
        assert queued["expected_flush_at"] == clock_two() + 60
    finally:
        await batches_two.stop()
        await delivery_two.stop()


@pytest.mark.asyncio
async def test_group_windows_are_independent(tmp_path: Path) -> None:
    clock = FakeClock()
    muse = FakeMuse()
    delivery, batches = make_stack(tmp_path, clock, muse)
    await delivery.start()
    await batches.start()
    try:
        await batches.set_batch_window(
            session_id=SESSION_ONE,
            batch_key="a",
            quiet_seconds=30,
        )
        await batches.set_batch_window(
            session_id=SESSION_ONE,
            batch_key="b",
            quiet_seconds=60,
        )
        await batches.submit_message(
            text="group a",
            session_id=SESSION_ONE,
            idempotency_key=None,
            batch_quiet_seconds=None,
            batch_key="a",
            batch_max_wait_seconds=None,
        )
        await batches.submit_message(
            text="group b",
            session_id=SESSION_ONE,
            idempotency_key=None,
            batch_quiet_seconds=None,
            batch_key="b",
            batch_max_wait_seconds=None,
        )
        clock.advance(30)
        await batches.wake()
        await _wait_for(lambda: len(muse.calls) == 1)
        assert muse.calls[0]["text"] == "group a"
        clock.advance(30)
        await batches.wake()
        await _wait_for(lambda: len(muse.calls) == 2)
        assert muse.calls[1]["text"] == "group b"
    finally:
        await batches.stop()
        await delivery.stop()


@pytest.mark.asyncio
async def test_restart_recovers_due_and_future_batches_once(
    tmp_path: Path,
) -> None:
    clock = FakeClock()
    muse = FakeMuse()
    delivery, batches = make_stack(tmp_path, clock, muse)
    await delivery.start()
    await batches.start()
    try:
        await batches.submit_batched(
            text="due across restart",
            session_id=SESSION_ONE,
            idempotency_key="restart-due",
            batch_quiet_seconds=30,
            batch_key="",
            batch_max_wait_seconds=30,
        )
        await batches.submit_batched(
            text="future across restart",
            session_id=SESSION_ONE,
            idempotency_key="restart-future",
            batch_quiet_seconds=100,
            batch_key="later",
            batch_max_wait_seconds=100,
        )
    finally:
        await batches.stop()
        await delivery.stop()
    assert muse.calls == []

    clock_two = FakeClock(BASE_TIME + 31)
    muse_two = FakeMuse()
    delivery_two, batches_two = make_stack(
        tmp_path,
        clock_two,
        muse_two,
    )
    await delivery_two.start()
    await batches_two.start()
    try:
        await _wait_for(lambda: len(muse_two.calls) == 1)
        assert muse_two.calls[0]["text"] == "due across restart"
        await asyncio.sleep(0.03)
        assert len(muse_two.calls) == 1

        clock_two.advance(70)
        await batches_two.wake()
        await _wait_for(lambda: len(muse_two.calls) == 2)
        assert {
            call["text"] for call in muse_two.calls
        } == {
            "due across restart",
            "future across restart",
        }
    finally:
        await batches_two.stop()
        await delivery_two.stop()

    clock_three = FakeClock(BASE_TIME + 200)
    muse_three = FakeMuse()
    delivery_three, batches_three = make_stack(
        tmp_path,
        clock_three,
        muse_three,
    )
    await delivery_three.start()
    await batches_three.start()
    try:
        await asyncio.sleep(0.05)
        assert muse_three.calls == []
        assert batches_three.stats()["mcp_batches_pending"] == 0
    finally:
        await batches_three.stop()
        await delivery_three.stop()


@pytest.mark.asyncio
async def test_batch_ack_uncertain_is_ambiguous_and_never_resent(
    tmp_path: Path,
) -> None:
    clock = FakeClock()
    muse = FakeMuse()
    muse.errors.append(MuseSendUncertain("batch ack lost"))
    delivery, batches = make_stack(tmp_path, clock, muse)
    await delivery.start()
    await batches.start()
    try:
        first = await batches.submit_batched(
            text="uncertain one",
            session_id=SESSION_ONE,
            idempotency_key="uncertain-1",
            batch_quiet_seconds=180,
            batch_key="",
            batch_max_wait_seconds=None,
        )
        await batches.submit_batched(
            text="uncertain two",
            session_id=SESSION_ONE,
            idempotency_key="uncertain-2",
            batch_quiet_seconds=180,
            batch_key="",
            batch_max_wait_seconds=None,
        )
        result = await batches.flush(
            session_id=SESSION_ONE,
            batch_key="",
        )
        assert result["status"] == "ambiguous"
        assert result["batch_id"] == first["batch_id"]
        assert len(muse.calls) == 1

        after = await batches.submit_batched(
            text="new batch after ambiguous",
            session_id=SESSION_ONE,
            idempotency_key="after-ambiguous",
            batch_quiet_seconds=180,
            batch_key="",
            batch_max_wait_seconds=None,
        )
        assert after["batch_id"] != first["batch_id"]
        clock.advance(181)
        await batches.wake()
        await _wait_for(lambda: len(muse.calls) == 2)
        assert muse.calls[1]["text"] == "new batch after ambiguous"
        assert all(
            call["text"] != "uncertain one\n\nuncertain two"
            for call in muse.calls[1:]
        )
    finally:
        await batches.stop()
        await delivery.stop()


@pytest.mark.asyncio
async def test_crash_after_delivery_enqueue_does_not_resend_batch(
    tmp_path: Path,
) -> None:
    clock = FakeClock()
    muse = FakeMuse()
    delivery, batches = make_stack(tmp_path, clock, muse)
    await delivery.start()
    await batches.start()
    try:
        pending = await batches.submit_batched(
            text="crash one",
            session_id=SESSION_ONE,
            idempotency_key="crash-1",
            batch_quiet_seconds=180,
            batch_key="",
            batch_max_wait_seconds=None,
        )
        await batches.submit_batched(
            text="crash two",
            session_id=SESSION_ONE,
            idempotency_key="crash-2",
            batch_quiet_seconds=180,
            batch_key="",
            batch_max_wait_seconds=None,
        )
        batch_id = pending["batch_id"]
        combined = "crash one\n\ncrash two"
        already = await delivery.enqueue(
            text=combined,
            session_id=SESSION_ONE,
            idempotency_key=batch_id,
        )
        assert already["status"] == "queued"
        await _wait_for(lambda: len(muse.calls) == 1)
        await _wait_for(
            lambda: delivery.stats()["mcp_delivery_delivered"] == 1
        )

        path = tmp_path / "mcp" / "batches" / f"{batch_id}.json"
        record = json.loads(path.read_text(encoding="utf-8"))
        record["state"] = "flushing"
        record["next_flush_attempt_at"] = BASE_TIME
        path.write_text(
            json.dumps(record, ensure_ascii=False, separators=(",", ":")),
            encoding="utf-8",
        )
    finally:
        await batches.stop()
        await delivery.stop()

    clock_two = FakeClock(BASE_TIME + 181)
    muse_two = FakeMuse()
    delivery_two, batches_two = make_stack(
        tmp_path,
        clock_two,
        muse_two,
    )
    await delivery_two.start()
    await batches_two.start()
    try:
        await _wait_for(
            lambda: batches_two.stats()["mcp_batches_pending"] == 0
        )
        await asyncio.sleep(0.03)
        assert muse_two.calls == []
        stored = json.loads(path.read_text(encoding="utf-8"))
        assert stored["state"] == "closed"
        assert all("text" not in message for message in stored["messages"])
    finally:
        await batches_two.stop()
        await delivery_two.stop()


@pytest.mark.asyncio
async def test_batched_message_idempotency_survives_flush(
    tmp_path: Path,
) -> None:
    clock = FakeClock()
    muse = FakeMuse()
    delivery, batches = make_stack(tmp_path, clock, muse)
    await delivery.start()
    await batches.start()
    try:
        first = await batches.submit_batched(
            text="hello",
            session_id=SESSION_ONE,
            idempotency_key="same-key",
            batch_quiet_seconds=60,
            batch_key="",
            batch_max_wait_seconds=None,
        )
        duplicate = await batches.submit_batched(
            text="hello",
            session_id=SESSION_ONE,
            idempotency_key="same-key",
            batch_quiet_seconds=300,
            batch_key="",
            batch_max_wait_seconds=None,
        )
        assert duplicate["batch_id"] == first["batch_id"]
        assert duplicate["message_count"] == 1
        assert duplicate["quiet_deadline"] == first["quiet_deadline"]
        with pytest.raises(McpIdempotencyConflict):
            await batches.submit_batched(
                text="different",
                session_id=SESSION_ONE,
                idempotency_key="same-key",
                batch_quiet_seconds=60,
                batch_key="",
                batch_max_wait_seconds=None,
            )
        with pytest.raises(McpIdempotencyConflict):
            await batches.submit_batched(
                text="hello",
                session_id=SESSION_ONE,
                idempotency_key="same-key",
                batch_quiet_seconds=60,
                batch_key="other",
                batch_max_wait_seconds=None,
            )

        await batches.flush(
            session_id=SESSION_ONE,
            batch_key="",
        )
        after_flush = await batches.submit_batched(
            text="hello",
            session_id=SESSION_ONE,
            idempotency_key="same-key",
            batch_quiet_seconds=60,
            batch_key="",
            batch_max_wait_seconds=None,
        )
        assert after_flush["batch_id"] == first["batch_id"]
        assert after_flush["batch_state"] == "closed"
        assert after_flush["message_count"] == 1
        assert len(muse.calls) == 1
        assert batches.stats()["mcp_batches_pending"] == 0
    finally:
        await batches.stop()
        await delivery.stop()


@pytest.mark.asyncio
async def test_batch_message_count_and_length_limits_flush_early(
    tmp_path: Path,
) -> None:
    clock = FakeClock()
    muse = FakeMuse()
    delivery, batches = make_stack(
        tmp_path / "count",
        clock,
        muse,
        max_messages=2,
    )
    await delivery.start()
    await batches.start()
    try:
        await batches.submit_batched(
            text="one",
            session_id=SESSION_ONE,
            idempotency_key=None,
            batch_quiet_seconds=180,
            batch_key="",
            batch_max_wait_seconds=None,
        )
        second = await batches.submit_batched(
            text="two",
            session_id=SESSION_ONE,
            idempotency_key=None,
            batch_quiet_seconds=180,
            batch_key="",
            batch_max_wait_seconds=None,
        )
        await _wait_for(lambda: len(muse.calls) == 1)
        assert second["batch_state"] == "closed"
        assert muse.calls[0]["text"] == "one\n\ntwo"
        third = await batches.submit_batched(
            text="three",
            session_id=SESSION_ONE,
            idempotency_key=None,
            batch_quiet_seconds=180,
            batch_key="",
            batch_max_wait_seconds=None,
        )
        assert third["batch_id"] != second["batch_id"]
        assert third["message_count"] == 1
        assert third["batch_state"] == "open"
    finally:
        await batches.stop()
        await delivery.stop()

    clock_two = FakeClock()
    muse_two = FakeMuse()
    delivery_two, batches_two = make_stack(
        tmp_path / "chars",
        clock_two,
        muse_two,
        max_chars=11,
    )
    await delivery_two.start()
    await batches_two.start()
    try:
        await batches_two.submit_batched(
            text="12345",
            session_id=SESSION_ONE,
            idempotency_key=None,
            batch_quiet_seconds=180,
            batch_key="",
            batch_max_wait_seconds=None,
        )
        exact = await batches_two.submit_batched(
            text="6789",
            session_id=SESSION_ONE,
            idempotency_key=None,
            batch_quiet_seconds=180,
            batch_key="",
            batch_max_wait_seconds=None,
        )
        await _wait_for(lambda: len(muse_two.calls) == 1)
        assert exact["batch_state"] == "closed"
        assert muse_two.calls[0]["text"] == "12345\n\n6789"
        later = await batches_two.submit_batched(
            text="later",
            session_id=SESSION_ONE,
            idempotency_key=None,
            batch_quiet_seconds=180,
            batch_key="",
            batch_max_wait_seconds=None,
        )
        assert later["batch_id"] != exact["batch_id"]
        assert later["batch_state"] == "open"
    finally:
        await batches_two.stop()
        await delivery_two.stop()


@pytest.mark.asyncio
async def test_batch_502_uses_cookie_fallback_and_sends_combined_once(
    tmp_path: Path,
) -> None:
    clock = FakeClock()
    primary = DualEndpoint("gadget")
    fallback = DualEndpoint("web")
    primary.errors.append(MuseSendRejected(502))
    dual = DualMuseClient(primary, fallback)
    delivery, batches = make_stack(tmp_path, clock, dual)
    await delivery.start()
    await batches.start()
    try:
        await batches.submit_batched(
            text="first half",
            session_id=SESSION_ONE,
            idempotency_key=None,
            batch_quiet_seconds=180,
            batch_key="",
            batch_max_wait_seconds=None,
        )
        await batches.submit_batched(
            text="second half",
            session_id=SESSION_ONE,
            idempotency_key=None,
            batch_quiet_seconds=180,
            batch_key="",
            batch_max_wait_seconds=None,
        )
        result = await batches.flush(
            session_id=SESSION_ONE,
            batch_key="",
        )
    finally:
        await batches.stop()
        await delivery.stop()
        await dual.close()
    assert result["status"] == "delivered"
    assert result["channel"] == "web"
    assert len(primary.sent) == 1
    assert len(fallback.sent) == 1
    assert fallback.sent[0]["text"] == "first half\n\nsecond half"


@pytest.mark.asyncio
async def test_batch_audit_log_has_counts_but_not_message_text(
    tmp_path: Path,
) -> None:
    clock = FakeClock()
    muse = FakeMuse()
    delivery, batches = make_stack(tmp_path, clock, muse)
    messages: List[str] = []

    class Handler(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            messages.append(record.getMessage())

    logger = logging.getLogger("wechat_muse_bridge.mcp_batches")
    handler = Handler(level=logging.INFO)
    previous_level = logger.level
    logger.setLevel(logging.INFO)
    logger.addHandler(handler)
    await delivery.start()
    await batches.start()
    try:
        await batches.submit_batched(
            text="secret-one",
            session_id=SESSION_ONE,
            idempotency_key=None,
            batch_quiet_seconds=180,
            batch_key="",
            batch_max_wait_seconds=None,
        )
        await batches.submit_batched(
            text="secret-two",
            session_id=SESSION_ONE,
            idempotency_key=None,
            batch_quiet_seconds=180,
            batch_key="",
            batch_max_wait_seconds=None,
        )
        result = await batches.flush(
            session_id=SESSION_ONE,
            batch_key="",
        )
    finally:
        logger.removeHandler(handler)
        logger.setLevel(previous_level)
        await batches.stop()
        await delivery.stop()
    assert result["status"] == "delivered"
    output = "\n".join(messages)
    assert "MCP batch flushed" in output
    assert "batch_id=" in output
    assert "message_count=2" in output
    assert "total_chars=22" in output
    assert "result=" in output
    assert "elapsed_ms=" in output
    assert "secret-one" not in output
    assert "secret-two" not in output
