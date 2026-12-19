from __future__ import annotations

import os
from pathlib import Path

from wechat_muse_bridge.storage import (
    ContextStore,
    DurableInbox,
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


def test_durable_inbox_recovers_interrupted_send_as_ambiguous(tmp_path: Path) -> None:
    inbox = DurableInbox(tmp_path / "queue")
    inbox.enqueue({"message_id": "99"}, "owner")
    inbox.claim("99")
    recovered = DurableInbox(tmp_path / "queue").recover()
    assert recovered["pending"] == []
    assert len(recovered["interrupted"]) == 1
    assert recovered["interrupted"][0]["state"] == "ambiguous"
    assert inbox.list_pending() == []

