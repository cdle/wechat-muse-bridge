"""Private, atomic on-disk state used by the bridge."""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import tempfile
import time
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional, Tuple

TYPING_TICKET_MAX_AGE_S = 9 * 60


class StateError(RuntimeError):
    pass


class InboxFull(StateError):
    """The durable inbound queue reached its configured safety bound."""


def ensure_private_dir(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True, mode=0o700)
    with contextlib.suppress(OSError):
        os.chmod(path, 0o700)


def ensure_private_file(path: Path) -> None:
    if path.is_file():
        with contextlib.suppress(OSError):
            os.chmod(path, 0o600)


def _fsync_dir(directory: Path) -> None:
    try:
        descriptor = os.open(directory, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    except OSError:
        return
    try:
        os.fsync(descriptor)
    except OSError:
        pass
    finally:
        os.close(descriptor)


def atomic_write_bytes(path: Path, data: bytes, mode: int = 0o600) -> None:
    ensure_private_dir(path.parent)
    fd, temporary = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    tmp_path = Path(temporary)
    try:
        os.fchmod(fd, mode)
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, path)
        with contextlib.suppress(OSError):
            os.chmod(path, mode)
        _fsync_dir(path.parent)
    except BaseException:
        with contextlib.suppress(OSError):
            os.close(fd)
        with contextlib.suppress(OSError):
            tmp_path.unlink()
        raise


def atomic_write_json(path: Path, value: Any, mode: int = 0o600) -> None:
    encoded = json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    atomic_write_bytes(path, encoded, mode=mode)


def read_json(path: Path, default: Any = None) -> Any:
    try:
        raw = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return default
    except OSError as exc:
        raise StateError(f"cannot read {path.name}: {type(exc).__name__}") from exc
    try:
        return json.loads(raw)
    except (ValueError, RecursionError) as exc:
        raise StateError(f"invalid JSON in {path.name}") from exc


class SeenStore:
    """Bounded persistent message-id set stored in a private JSON file."""

    def __init__(self, path: Path, limit: int = 5000) -> None:
        self.path = path
        self.limit = limit
        self._ids: List[str] = []
        self._set: set[str] = set()
        ensure_private_file(path)
        data = read_json(path, [])
        if isinstance(data, list):
            for value in data:
                text = str(value)
                if text and text not in self._set:
                    self._ids.append(text)
                    self._set.add(text)
            self._ids = self._ids[-self.limit :]
            self._set = set(self._ids)

    def __contains__(self, message_id: str) -> bool:
        return message_id in self._set

    def add(self, message_id: str) -> bool:
        if message_id in self._set:
            return False
        self._ids.append(message_id)
        self._set.add(message_id)
        while len(self._ids) > self.limit:
            removed = self._ids.pop(0)
            self._set.discard(removed)
        return True

    def extend(self, message_ids: Iterable[str]) -> List[str]:
        added: List[str] = []
        for message_id in message_ids:
            text = str(message_id)
            if text and self.add(text):
                added.append(text)
        return added

    def save(self) -> None:
        atomic_write_json(self.path, self._ids)


class ContextStore:
    """Per-owner context token and typing ticket cache."""

    def __init__(self, path: Path) -> None:
        self.path = path
        ensure_private_file(path)
        raw = read_json(path, {})
        self._data: Dict[str, Dict[str, Any]] = raw if isinstance(raw, dict) else {}

    def set_context(self, user_id: str, token: str) -> None:
        if not token:
            return
        row = dict(self._data.get(user_id) or {})
        row["context_token"] = token
        row["updated_at"] = int(time.time())
        self._data[user_id] = row
        self.save()

    def context_token(self, user_id: str) -> Optional[str]:
        row = self._data.get(user_id)
        token = row.get("context_token") if isinstance(row, dict) else None
        return token if isinstance(token, str) and token else None

    def set_typing_ticket(
        self,
        user_id: str,
        ticket: str,
        *,
        now: Optional[float] = None,
    ) -> None:
        if not ticket:
            return
        row = dict(self._data.get(user_id) or {})
        row["typing_ticket"] = ticket
        row["typing_ticket_at"] = int(time.time() if now is None else now)
        self._data[user_id] = row
        self.save()

    def typing_ticket(
        self,
        user_id: str,
        max_age_s: int = TYPING_TICKET_MAX_AGE_S,
        now: Optional[float] = None,
    ) -> Optional[str]:
        row = self._data.get(user_id)
        if not isinstance(row, dict):
            return None
        ticket = row.get("typing_ticket")
        saved_at = row.get("typing_ticket_at", 0)
        current = time.time() if now is None else now
        if (
            isinstance(ticket, str)
            and ticket
            and isinstance(saved_at, (int, float))
            and current - float(saved_at) <= max_age_s
        ):
            return ticket
        return None

    def save(self) -> None:
        atomic_write_json(self.path, self._data)


class DurableInbox:
    """Crash-safe inbound queue.

    A claimed entry is marked ``sending`` before network I/O. If the process dies
    there, startup converts it to ``ambiguous`` and never retries it, preventing
    duplicate Muse execution.
    """

    def __init__(
        self,
        queue_dir: Path,
        *,
        max_pending: int = 2000,
        max_ambiguous: int = 2000,
    ) -> None:
        if max_pending < 1:
            raise ValueError("max_pending must be positive")
        if max_ambiguous < 1:
            raise ValueError("max_ambiguous must be positive")
        self.root = queue_dir
        self.pending_dir = queue_dir / "pending"
        self.ambiguous_dir = queue_dir / "ambiguous"
        self.max_pending = max_pending
        self.max_ambiguous = max_ambiguous
        ensure_private_dir(self.root)
        ensure_private_dir(self.pending_dir)
        ensure_private_dir(self.ambiguous_dir)
        self._pending_files = {
            path.name for path in self.pending_dir.glob("*.json")
        }

    @staticmethod
    def _key(message_id: str) -> str:
        return hashlib.sha256(message_id.encode("utf-8")).hexdigest()[:40] + ".json"

    def _pending_path(self, message_id: str) -> Path:
        return self.pending_dir / self._key(message_id)

    def _ambiguous_path(self, message_id: str) -> Path:
        return self.ambiguous_dir / self._key(message_id)

    @staticmethod
    def _read(path: Path) -> Optional[Dict[str, Any]]:
        value = read_json(path, None)
        return value if isinstance(value, dict) else None

    def enqueue(self, message: Mapping[str, Any], owner_id: str) -> Tuple[bool, str]:
        raw_id = message.get("message_id")
        message_id = str(raw_id) if raw_id is not None else ""
        if not message_id:
            raise StateError("message has no message_id")
        path = self._pending_path(message_id)
        if path.exists() or self._ambiguous_path(message_id).exists():
            return False, message_id
        if not self.has_capacity():
            raise InboxFull(
                f"durable inbound queue reached its {self.max_pending}-item limit"
            )
        record = {
            "id": message_id,
            "owner_id": owner_id,
            "message": dict(message),
            "state": "pending",
            "created_at": time.time(),
            "attempted_at": None,
        }
        atomic_write_json(path, record)
        self._pending_files.add(path.name)
        return True, message_id

    def has_capacity(self) -> bool:
        return len(self._pending_files) < self.max_pending

    def capacity_remaining(self) -> int:
        return max(0, self.max_pending - len(self._pending_files))

    def recover(self) -> Dict[str, List[Dict[str, Any]]]:
        pending: List[Dict[str, Any]] = []
        ambiguous: List[Dict[str, Any]] = []
        interrupted: List[Dict[str, Any]] = []
        for path in sorted(self.pending_dir.glob("*.json")):
            item = self._read(path)
            if not item or not item.get("id"):
                continue
            if item.get("state") == "sending":
                item["state"] = "ambiguous"
                item["reason"] = "process_interrupted_while_sending"
                item["notified"] = False
                target = self._ambiguous_path(str(item["id"]))
                atomic_write_json(target, item)
                with contextlib.suppress(FileNotFoundError):
                    path.unlink()
                ambiguous.append(item)
                interrupted.append(item)
            else:
                pending.append(item)
        for path in sorted(self.ambiguous_dir.glob("*.json")):
            item = self._read(path)
            if item and item.get("id"):
                ambiguous.append(item)
        self._pending_files = {
            path.name for path in self.pending_dir.glob("*.json")
        }
        pending.sort(key=lambda item: (item.get("created_at", 0), str(item.get("id"))))
        return {
            "pending": pending,
            "ambiguous": ambiguous,
            "interrupted": interrupted,
        }

    def list_pending(self) -> List[Dict[str, Any]]:
        items: List[Dict[str, Any]] = []
        for path in self.pending_dir.glob("*.json"):
            item = self._read(path)
            if item and item.get("state") == "pending":
                items.append(item)
        items.sort(key=lambda item: (item.get("created_at", 0), str(item.get("id"))))
        return items

    def claim(self, message_id: str) -> Optional[Dict[str, Any]]:
        path = self._pending_path(message_id)
        item = self._read(path)
        if not item or item.get("state") != "pending":
            return None
        item["state"] = "sending"
        item["attempted_at"] = time.time()
        atomic_write_json(path, item)
        return item

    def release(self, message_id: str) -> None:
        path = self._pending_path(message_id)
        item = self._read(path)
        if item and item.get("state") == "sending":
            item["state"] = "pending"
            item["attempted_at"] = None
            atomic_write_json(path, item)

    def mark_sent(self, message_id: str) -> None:
        with contextlib.suppress(FileNotFoundError):
            self._pending_path(message_id).unlink()
        self._pending_files.discard(self._pending_path(message_id).name)
        with contextlib.suppress(FileNotFoundError):
            self._ambiguous_path(message_id).unlink()

    def mark_ambiguous(self, message_id: str, reason: str) -> None:
        pending_path = self._pending_path(message_id)
        item = self._read(pending_path)
        if not item:
            return
        item["state"] = "ambiguous"
        item["reason"] = reason
        item["notified"] = False
        item["ambiguous_at"] = time.time()
        atomic_write_json(self._ambiguous_path(message_id), item)
        with contextlib.suppress(FileNotFoundError):
            pending_path.unlink()
        self._pending_files.discard(pending_path.name)
        self.prune_ambiguous(self.max_ambiguous)

    def ambiguous_to_notify(self) -> List[Dict[str, Any]]:
        items: List[Dict[str, Any]] = []
        for path in self.ambiguous_dir.glob("*.json"):
            item = self._read(path)
            if item and item.get("id") and not item.get("notified"):
                items.append(item)
        items.sort(key=lambda item: (item.get("created_at", 0), str(item.get("id"))))
        return items

    def mark_ambiguous_notified(self, message_id: str) -> None:
        path = self._ambiguous_path(message_id)
        item = self._read(path)
        if item:
            item["notified"] = True
            atomic_write_json(path, item)

    def prune_ambiguous(self, max_items: Optional[int] = None) -> int:
        limit = self.max_ambiguous if max_items is None else max_items
        if limit < 1:
            return 0
        entries: List[Tuple[float, Path]] = []
        for path in self.ambiguous_dir.glob("*.json"):
            item = self._read(path)
            if not item:
                continue
            timestamp = item.get("ambiguous_at", item.get("created_at", 0))
            entries.append(
                (
                    float(timestamp)
                    if isinstance(timestamp, (int, float))
                    and not isinstance(timestamp, bool)
                    else 0.0,
                    path,
                )
            )
        entries.sort(key=lambda entry: (entry[0], entry[1].name))
        removed = 0
        for _, path in entries[:-limit]:
            with contextlib.suppress(FileNotFoundError):
                path.unlink()
                removed += 1
        return removed

    def counts(self) -> Dict[str, int]:
        pending = sum(
            1
            for path in self.pending_dir.glob("*.json")
            if (self._read(path) or {}).get("state") in {"pending", "sending"}
        )
        ambiguous = sum(
            1 for path in self.ambiguous_dir.glob("*.json") if self._read(path)
        )
        return {"pending": pending, "ambiguous": ambiguous}


class JsonRecordStore:
    """Small bounded key/value JSON record store (quotes, handled IDs, options)."""

    def __init__(self, path: Path, max_items: int = 2000) -> None:
        self.path = path
        self.max_items = max_items
        ensure_private_file(path)
        raw = read_json(path, {})
        self._data: Dict[str, Any] = raw if isinstance(raw, dict) else {}

    def get(self, key: str) -> Any:
        return self._data.get(key)

    def items(self) -> List[Tuple[str, Any]]:
        return list(self._data.items())

    def put(self, key: str, value: Any) -> None:
        self._data.pop(key, None)
        self._data[key] = value
        while len(self._data) > self.max_items:
            oldest = next(iter(self._data))
            self._data.pop(oldest, None)
        self.save()

    def discard(self, key: str) -> None:
        if key in self._data:
            self._data.pop(key, None)
            self.save()

    def clear(self) -> None:
        if self._data:
            self._data.clear()
            self.save()

    def save(self) -> None:
        atomic_write_json(self.path, self._data)


def walk_json_files(directory: Path) -> Iterable[Path]:
    if not directory.exists():
        return ()
    return sorted(directory.glob("*.json"))


def transform_record(path: Path, transform: Callable[[Dict[str, Any]], Dict[str, Any]]) -> None:
    value = read_json(path, None)
    if not isinstance(value, dict):
        return
    next_value = transform(dict(value))
    if next_value != value:
        atomic_write_json(path, next_value)

