from __future__ import annotations

import os
from pathlib import Path

import pytest

from wechat_muse_bridge.storage import (
    ContextStore,
    DurableInbox,
    InboxFull,
    JsonRecordStore,
    SeenStore,
    atomic_write_json,
)


def test_private_atomic_json_mode(tmp_path: Path) -> None:
    path = tmp_path / "private" / "state.json"
    atomic_write_json(path, {"ok": True})
    assert path.read_text(encoding="utf-8") == '{"ok":true}'
    # Some SMB/NAS mounts flatten 0600 to 0700 even though chmod succeeds.
    # The security invariant we can verify everywhere is no group/other bits.
    assert os.stat(path).st_mode & 0o077 == 0
    assert os.stat(path.parent).st_mode & 0o077 == 0


def test_seen_store_is_bounded_and_persistent(tmp_path: Path) -> None:
    path = tmp_path / "seen.json"
    seen = SeenStore(path, limit=3)
    assert seen.extend(["1", "2", "1", "3"]) == ["1", "2", "3"]
    seen.save()
    seen.add("4")
    seen.save()
    restored = SeenStore(path, limit=3)
    assert "1" not in restored
    assert all(value in restored for value in ("2", "3", "4"))


def test_json_record_store_is_bounded_for_idempotency_records(tmp_path: Path) -> None:
    path = tmp_path / "outbound_seen.json"
    store = JsonRecordStore(path, max_items=2)
    store.put("assistant:1", {"state": "sent"})
    store.put("assistant:2", {"state": "sent"})
    store.put("assistant:3", {"state": "sent"})
    assert store.get("assistant:1") is None
    assert store.get("assistant:2") == {"state": "sent"}
    assert store.get("assistant:3") == {"state": "sent"}
    restored = JsonRecordStore(path, max_items=2)
    assert restored.get("assistant:1") is None
    assert restored.get("assistant:2") == {"state": "sent"}
    assert restored.get("assistant:3") == {"state": "sent"}


def test_context_store_persists_tokens_and_typing_ticket(tmp_path: Path) -> None:
    path = tmp_path / "contexts.json"
    store = ContextStore(path)
    store.set_context("owner", "ctx")
    store.set_typing_ticket("owner", "ticket")
    restored = ContextStore(path)
    assert restored.context_token("owner") == "ctx"
    assert restored.typing_ticket("owner") == "ticket"


def test_typing_ticket_cache_expires_after_nine_minutes(tmp_path: Path) -> None:
    store = ContextStore(tmp_path / "contexts.json")
    store.set_typing_ticket("owner", "ticket", now=1000.0)

    assert store.typing_ticket("owner", now=1000.0 + 9 * 60) == "ticket"
    assert store.typing_ticket("owner", now=1000.0 + 9 * 60 + 1) is None


def test_durable_inbox_order_and_no_duplicate(tmp_path: Path) -> None:
    inbox = DurableInbox(tmp_path / "queue")
    message = {"message_id": "42", "from_user_id": "owner", "item_list": []}
    assert inbox.enqueue(message, "owner") == (True, "42")
    assert inbox.enqueue(message, "owner") == (False, "42")
    pending = inbox.list_pending()
    assert [item["id"] for item in pending] == ["42"]
    claimed = inbox.claim("42")
    assert claimed is not None and claimed["state"] == "sending"
    inbox.mark_sent("42")
    assert inbox.counts() == {"pending": 0, "ambiguous": 0}


def test_durable_inbox_applies_bounded_backpressure_without_dropping(
    tmp_path: Path,
) -> None:
    inbox = DurableInbox(tmp_path / "queue", max_pending=2)
    assert inbox.enqueue({"message_id": "1"}, "owner")[0] is True
    assert inbox.enqueue({"message_id": "2"}, "owner")[0] is True
    assert inbox.has_capacity() is False
    with pytest.raises(InboxFull, match="2-item limit"):
        inbox.enqueue({"message_id": "3"}, "owner")
    assert [item["id"] for item in inbox.list_pending()] == ["1", "2"]

    inbox.claim("1")
    inbox.mark_sent("1")
    assert inbox.has_capacity() is True
    assert inbox.enqueue({"message_id": "3"}, "owner")[0] is True
    assert [item["id"] for item in inbox.list_pending()] == ["2", "3"]


def test_durable_inbox_recovers_interrupted_send_as_ambiguous(tmp_path: Path) -> None:
    inbox = DurableInbox(tmp_path / "queue")
    inbox.enqueue({"message_id": "99"}, "owner")
    inbox.claim("99")
    recovered = DurableInbox(tmp_path / "queue").recover()
    assert recovered["pending"] == []
    assert len(recovered["interrupted"]) == 1
    assert recovered["interrupted"][0]["state"] == "ambiguous"
    assert inbox.list_pending() == []


def test_delivered_reconciliation_clears_ambiguous_and_prunes_old_records(
    tmp_path: Path,
) -> None:
    inbox = DurableInbox(tmp_path / "queue")
    for index in range(3):
        message_id = f"ambiguous-{index}"
        inbox.enqueue({"message_id": message_id}, "owner")
        inbox.claim(message_id)
        inbox.mark_ambiguous(message_id, "send_outcome_unknown")
    assert inbox.counts()["ambiguous"] == 3
    inbox.mark_sent("ambiguous-0")
    assert inbox.counts()["ambiguous"] == 2
    assert inbox.prune_ambiguous(max_items=1) == 1
    assert inbox.counts()["ambiguous"] == 1


def test_durable_inbox_auto_prunes_runtime_ambiguous_records(tmp_path: Path) -> None:
    inbox = DurableInbox(
        tmp_path / "queue",
        max_pending=10,
        max_ambiguous=2,
    )
    for index in range(3):
        message_id = f"ambiguous-{index}"
        inbox.enqueue({"message_id": message_id}, "owner")
        inbox.claim(message_id)
        inbox.mark_ambiguous(message_id, "send_outcome_unknown")

    assert inbox.counts()["ambiguous"] == 2
    remaining = inbox.ambiguous_to_notify()
    assert len(remaining) == 2

