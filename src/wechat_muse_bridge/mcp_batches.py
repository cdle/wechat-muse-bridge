"""Durable quiet-period batching for MCP messages."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import logging
import math
import re
import time
import uuid
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping, Optional, Tuple

from .mcp_delivery import (
    McpDeliveryError,
    McpDeliveryService,
    McpIdempotencyConflict,
    McpQueueFull,
    _idempotency_digest,
    _is_number,
    _text_digest,
)
from .storage import (
    StateError,
    atomic_write_json,
    ensure_private_dir,
    read_json,
)

log = logging.getLogger(__name__)

DEFAULT_BATCH_MAX_MESSAGES = 50
DEFAULT_BATCH_MAX_CHARS = 32000
MIN_BATCH_QUIET_SECONDS = 1.0
MAX_BATCH_QUIET_SECONDS = 3600.0
MIN_BATCH_MAX_WAIT_SECONDS = 1.0
MAX_BATCH_MAX_WAIT_SECONDS = 86400.0
MAX_BATCH_KEY_CHARS = 200
DEFAULT_BATCH_MAX_WAIT_MULTIPLIER = 3.0
DEFAULT_BATCH_MAX_WAIT_CAP_SECONDS = 3600.0
DEFAULT_RETRY_BASE_S = 2.0
DEFAULT_RETRY_MAX_S = 60.0
BATCH_STATES = frozenset({"open", "flushing", "closed"})
TERMINAL_BATCH_STATES = frozenset({"closed"})
BATCH_ID_RE = re.compile(r"b[0-9a-f]{32}")
SHA256_RE = re.compile(r"[0-9a-f]{64}")


def validate_batch_quiet_seconds(value: Any) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError("batch_quiet_seconds must be a number")
    number = float(value)
    if not math.isfinite(number):
        raise ValueError("batch_quiet_seconds must be finite")
    if number == 0.0:
        return 0.0
    if not MIN_BATCH_QUIET_SECONDS <= number <= MAX_BATCH_QUIET_SECONDS:
        raise ValueError(
            "batch_quiet_seconds must be 0 or between 1 and 3600"
        )
    return number


def validate_batch_max_wait_seconds(value: Any) -> Optional[float]:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError("batch_max_wait_seconds must be a number")
    number = float(value)
    if not math.isfinite(number):
        raise ValueError("batch_max_wait_seconds must be finite")
    if not MIN_BATCH_MAX_WAIT_SECONDS <= number <= MAX_BATCH_MAX_WAIT_SECONDS:
        raise ValueError(
            "batch_max_wait_seconds must be between 1 and 86400"
        )
    return number


def validate_batch_key(value: Any) -> str:
    if value is None:
        return ""
    if not isinstance(value, str):
        raise ValueError("batch_key must be a string")
    if len(value) > MAX_BATCH_KEY_CHARS or any(
        ord(character) < 0x20 or ord(character) == 0x7F
        for character in value
    ):
        raise ValueError(
            f"batch_key must be at most {MAX_BATCH_KEY_CHARS} characters "
            "without control characters"
        )
    return value


def default_batch_max_wait_seconds(quiet_seconds: float) -> float:
    return min(
        max(
            quiet_seconds * DEFAULT_BATCH_MAX_WAIT_MULTIPLIER,
            quiet_seconds,
        ),
        DEFAULT_BATCH_MAX_WAIT_CAP_SECONDS,
    )


class McpBatchStore:
    def __init__(
        self,
        root: Path,
        *,
        max_records: int,
        terminal_ttl_s: float,
    ) -> None:
        if max_records < 1:
            raise ValueError("max_records must be positive")
        if terminal_ttl_s <= 0:
            raise ValueError("terminal_ttl_s must be positive")
        self.root = root
        self.max_records = max_records
        self.terminal_ttl_s = terminal_ttl_s
        ensure_private_dir(root)
        self.records: Dict[str, Dict[str, Any]] = {}
        self.by_idempotency: Dict[str, str] = {}
        self._load()

    def _path(self, batch_id: str) -> Path:
        if not BATCH_ID_RE.fullmatch(batch_id):
            raise ValueError("invalid MCP batch id")
        return self.root / f"{batch_id}.json"

    @staticmethod
    def _valid_message(value: Any, state: str) -> bool:
        if not isinstance(value, dict):
            return False
        text_sha256 = value.get("text_sha256")
        idempotency_hash = value.get("idempotency_hash")
        received_at = value.get("received_at")
        if (
            not isinstance(text_sha256, str)
            or not SHA256_RE.fullmatch(text_sha256)
            or not _is_number(received_at)
        ):
            return False
        if idempotency_hash is not None and (
            not isinstance(idempotency_hash, str)
            or not SHA256_RE.fullmatch(idempotency_hash)
        ):
            return False
        if state != "closed":
            text = value.get("text")
            if not isinstance(text, str) or not text:
                return False
        return True

    @classmethod
    def _valid_record(cls, value: Any) -> bool:
        if not isinstance(value, dict):
            return False
        batch_id = value.get("batch_id")
        state = value.get("state")
        session_id = value.get("session_id")
        batch_key = value.get("batch_key")
        messages = value.get("messages")
        if (
            not isinstance(batch_id, str)
            or not BATCH_ID_RE.fullmatch(batch_id)
            or state not in BATCH_STATES
            or not isinstance(session_id, str)
            or not session_id
            or not isinstance(batch_key, str)
        ):
            return False
        if not isinstance(messages, list) or not messages:
            return False
        if not all(cls._valid_message(message, state) for message in messages):
            return False
        for key in (
            "created_at",
            "updated_at",
            "quiet_deadline",
            "max_wait_deadline",
            "expected_flush_at",
            "quiet_seconds",
            "max_wait_seconds",
            "total_chars",
        ):
            if not _is_number(value.get(key)):
                return False
        flush_attempts = value.get("flush_attempts", 0)
        if (
            not isinstance(flush_attempts, int)
            or isinstance(flush_attempts, bool)
            or flush_attempts < 0
        ):
            return False
        delivery_id = value.get("delivery_id")
        if delivery_id is not None and not isinstance(delivery_id, str):
            return False
        completed_at = value.get("completed_at")
        if completed_at is not None and not _is_number(completed_at):
            return False
        next_attempt = value.get("next_flush_attempt_at")
        if next_attempt is not None and not _is_number(next_attempt):
            return False
        return True

    def _load(self) -> None:
        for path in sorted(self.root.glob("*.json")):
            try:
                item = read_json(path, None)
            except StateError as exc:
                log.warning(
                    "MCP batch record could not be read "
                    "(record=%s, error=%s); skipping",
                    path.name,
                    type(exc).__name__,
                )
                continue
            if (
                not self._valid_record(item)
                or str(item.get("batch_id")) != path.stem
            ):
                log.warning(
                    "MCP batch record is invalid (record=%s); skipping",
                    path.name,
                )
                continue
            record = self._copy_record(item)
            if record["state"] == "closed":
                for message in record["messages"]:
                    message.pop("text", None)
            self.records[str(record["batch_id"])] = record
            for message in record["messages"]:
                idempotency_hash = message.get("idempotency_hash")
                if isinstance(idempotency_hash, str):
                    self.by_idempotency[idempotency_hash] = str(
                        record["batch_id"]
                    )
        self.prune_expired(time.time())

    @staticmethod
    def _copy_record(record: Mapping[str, Any]) -> Dict[str, Any]:
        copied: Dict[str, Any] = {}
        for key, value in record.items():
            if key == "messages":
                copied[key] = [
                    dict(message) for message in value
                ]
            else:
                copied[key] = value
        return copied

    def put(self, record: Mapping[str, Any]) -> None:
        atomic_write_json(self._path(str(record["batch_id"])), dict(record))

    def delete(self, batch_id: str) -> None:
        with contextlib.suppress(FileNotFoundError):
            self._path(batch_id).unlink()

    def add_memory(self, record: Mapping[str, Any]) -> None:
        batch_id = str(record["batch_id"])
        self.records[batch_id] = self._copy_record(record)
        for message in record["messages"]:
            idempotency_hash = message.get("idempotency_hash")
            if isinstance(idempotency_hash, str):
                self.by_idempotency[idempotency_hash] = batch_id

    def replace_memory(self, record: Mapping[str, Any]) -> None:
        batch_id = str(record["batch_id"])
        previous = self.records.get(batch_id)
        if previous is not None:
            for message in previous.get("messages", []):
                idempotency_hash = message.get("idempotency_hash")
                if (
                    isinstance(idempotency_hash, str)
                    and self.by_idempotency.get(idempotency_hash) == batch_id
                ):
                    self.by_idempotency.pop(idempotency_hash, None)
        self.add_memory(record)

    def prune_expired(self, now: float) -> int:
        cutoff = now - self.terminal_ttl_s
        removed = 0
        for batch_id, record in list(self.records.items()):
            if record.get("state") not in TERMINAL_BATCH_STATES:
                continue
            completed_at = record.get("completed_at")
            if not _is_number(completed_at) or float(completed_at) > cutoff:
                continue
            try:
                self.delete(batch_id)
            except OSError as exc:
                log.warning(
                    "MCP expired batch record could not be removed "
                    "(batch_id=%s, error=%s)",
                    batch_id,
                    type(exc).__name__,
                )
                continue
            self.records.pop(batch_id, None)
            for message in record.get("messages", []):
                idempotency_hash = message.get("idempotency_hash")
                if (
                    isinstance(idempotency_hash, str)
                    and self.by_idempotency.get(idempotency_hash) == batch_id
                ):
                    self.by_idempotency.pop(idempotency_hash, None)
            removed += 1
        return removed

    def group_records(
        self,
        session_id: str,
        batch_key: str,
    ) -> List[Dict[str, Any]]:
        records = [
            record
            for record in self.records.values()
            if record.get("session_id") == session_id
            and record.get("batch_key") == batch_key
        ]
        records.sort(
            key=lambda record: (
                float(record.get("created_at") or 0),
                str(record.get("batch_id") or ""),
            )
        )
        return records

    def open_batch(
        self,
        session_id: str,
        batch_key: str,
    ) -> Optional[Dict[str, Any]]:
        for record in reversed(self.group_records(session_id, batch_key)):
            if record.get("state") == "open":
                return record
        return None


class McpBatchGroupStore:
    """Persistent quiet-window settings for (session_id, batch_key) groups."""

    def __init__(self, root: Path, *, max_records: int) -> None:
        if max_records < 1:
            raise ValueError("max_records must be positive")
        self.root = root
        self.max_records = max_records
        ensure_private_dir(root)
        self._settings: Dict[Tuple[str, str], Dict[str, Any]] = {}
        self._hashes: Dict[Tuple[str, str], str] = {}
        self._load()

    @staticmethod
    def _group_hash(session_id: str, batch_key: str) -> str:
        encoded = (
            session_id.encode("utf-8")
            + b"\x00"
            + batch_key.encode("utf-8")
        )
        return hashlib.sha256(encoded).hexdigest()

    def _path(self, group_hash: str) -> Path:
        if not SHA256_RE.fullmatch(group_hash):
            raise ValueError("invalid MCP batch group hash")
        return self.root / f"{group_hash}.json"

    def _load(self) -> None:
        for path in sorted(self.root.glob("*.json")):
            try:
                item = read_json(path, None)
            except StateError as exc:
                log.warning(
                    "MCP batch group setting could not be read "
                    "(record=%s, error=%s); skipping",
                    path.name,
                    type(exc).__name__,
                )
                continue
            if not isinstance(item, dict):
                continue
            session_id = item.get("session_id")
            batch_key = item.get("batch_key")
            quiet_seconds = item.get("quiet_seconds")
            updated_at = item.get("updated_at")
            if (
                not isinstance(session_id, str)
                or not session_id
                or not isinstance(batch_key, str)
                or not _is_number(quiet_seconds)
                or not MIN_BATCH_QUIET_SECONDS
                <= float(quiet_seconds)
                <= MAX_BATCH_QUIET_SECONDS
                or not _is_number(updated_at)
            ):
                log.warning(
                    "MCP batch group setting is invalid (record=%s); skipping",
                    path.name,
                )
                continue
            group_hash = self._group_hash(session_id, batch_key)
            if group_hash != path.stem:
                log.warning(
                    "MCP batch group setting hash mismatch (record=%s); skipping",
                    path.name,
                )
                continue
            group = (session_id, batch_key)
            record = {
                "session_id": session_id,
                "batch_key": batch_key,
                "quiet_seconds": float(quiet_seconds),
                "updated_at": float(updated_at),
            }
            self._settings[group] = record
            self._hashes[group] = group_hash

    def get(self, session_id: str, batch_key: str) -> float:
        record = self._settings.get((session_id, batch_key))
        if record is None:
            return 0.0
        return float(record.get("quiet_seconds") or 0.0)

    def set(
        self,
        session_id: str,
        batch_key: str,
        quiet_seconds: float,
        now: float,
    ) -> None:
        quiet = validate_batch_quiet_seconds(quiet_seconds)
        group = (session_id, batch_key)
        group_hash = self._group_hash(session_id, batch_key)
        if quiet == 0.0:
            try:
                self._path(group_hash).unlink()
            except FileNotFoundError:
                pass
            except OSError as exc:
                raise McpDeliveryError(
                    "MCP batch group setting could not be removed"
                ) from exc
            self._settings.pop(group, None)
            self._hashes.pop(group, None)
            return
        if group not in self._settings and len(self._settings) >= self.max_records:
            raise McpQueueFull(
                "MCP batch group setting limit reached; set an existing group to 0 first"
            )
        record = {
            "session_id": session_id,
            "batch_key": batch_key,
            "quiet_seconds": quiet,
            "updated_at": now,
        }
        try:
            atomic_write_json(self._path(group_hash), record)
        except OSError as exc:
            raise McpDeliveryError(
                "MCP batch group setting could not be persisted"
            ) from exc
        self._settings[group] = record
        self._hashes[group] = group_hash


class McpBatchService:
    def __init__(
        self,
        *,
        delivery: McpDeliveryService,
        store: McpBatchStore,
        max_messages: int,
        max_chars: int,
        request_timeout_s: float,
        retry_base_s: float = DEFAULT_RETRY_BASE_S,
        retry_max_s: float = DEFAULT_RETRY_MAX_S,
        clock: Callable[[], float] = time.time,
    ) -> None:
        if max_messages < 1:
            raise ValueError("max_messages must be positive")
        if max_chars < 1:
            raise ValueError("max_chars must be positive")
        if request_timeout_s <= 0:
            raise ValueError("request_timeout_s must be positive")
        if retry_base_s <= 0 or retry_max_s < retry_base_s:
            raise ValueError("batch retry intervals are invalid")
        self._delivery = delivery
        self._store = store
        self._groups = McpBatchGroupStore(
            store.root.parent / "batch_groups",
            max_records=store.max_records,
        )
        self._max_messages = max_messages
        self._max_chars = max_chars
        self._request_timeout_s = float(request_timeout_s)
        self._retry_base_s = float(retry_base_s)
        self._retry_max_s = float(retry_max_s)
        self._clock = clock
        self._condition = asyncio.Condition()
        self._scheduler: Optional[asyncio.Task] = None
        self._stop_requested = False
        self._next_prune_at = self._clock() + 60.0

    async def start(self) -> None:
        if self._scheduler is not None:
            return
        if self._stop_requested:
            raise RuntimeError("MCP batch service has been stopped")
        self._scheduler = asyncio.create_task(
            self._scheduler_loop(),
            name="mcp-batch-scheduler",
        )

    async def stop(self, timeout: float = 10.0) -> None:
        self._stop_requested = True
        async with self._condition:
            self._condition.notify_all()
        task = self._scheduler
        if task is None:
            return
        try:
            await asyncio.wait_for(task, timeout=timeout)
        except asyncio.TimeoutError:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        self._scheduler = None

    async def wake(self) -> None:
        async with self._condition:
            self._condition.notify_all()

    def stats(self) -> Dict[str, Any]:
        result = self._delivery.stats()
        open_records = [
            record
            for record in self._store.records.values()
            if record.get("state") == "open"
        ]
        flushing_records = [
            record
            for record in self._store.records.values()
            if record.get("state") == "flushing"
        ]
        next_times: List[float] = []
        for record in open_records:
            _, _, expected = self._effective_open_window(record)
            next_times.append(expected)
        for record in flushing_records:
            value = record.get(
                "next_flush_attempt_at",
                record.get("updated_at"),
            )
            if _is_number(value):
                next_times.append(float(value))
        total = len(self._store.records)
        result.update(
            {
                "mcp_batches_pending": len(open_records) + len(flushing_records),
                "mcp_batches_open": len(open_records),
                "mcp_batches_flushing": len(flushing_records),
                "mcp_batches_next_flush_at": (
                    min(next_times) if next_times else None
                ),
                "mcp_batches_limit": self._store.max_records,
                "mcp_batches_remaining": max(
                    0, self._store.max_records - total
                ),
                "mcp_batches_worker_running": bool(
                    self._scheduler is not None
                    and not self._scheduler.done()
                ),
            }
        )
        return result

    async def submit_message(
        self,
        *,
        text: str,
        session_id: str,
        idempotency_key: Optional[str],
        batch_quiet_seconds: Optional[float],
        batch_key: str,
        batch_max_wait_seconds: Optional[float],
    ) -> Dict[str, Any]:
        self._validate_text(text)
        explicit_quiet = (
            None
            if batch_quiet_seconds is None
            else validate_batch_quiet_seconds(batch_quiet_seconds)
        )
        key = validate_batch_key(batch_key)
        max_wait = validate_batch_max_wait_seconds(
            batch_max_wait_seconds
        )
        text_sha256 = _text_digest(text)
        idempotency_hash = (
            _idempotency_digest(idempotency_key)
            if idempotency_key is not None
            else None
        )
        now = self._clock()
        async with self._condition:
            self._prune_expired_locked(now)
            duplicate_batch = self._batch_idempotency_locked(
                text_sha256=text_sha256,
                session_id=session_id,
                batch_key=key,
                idempotency_hash=idempotency_hash,
            )
            if duplicate_batch is not None:
                return self._batch_info(duplicate_batch)
            immediate_duplicate = await self._delivery.lookup_idempotency(
                text=text,
                session_id=session_id,
                idempotency_key=idempotency_key,
            )
            if immediate_duplicate is not None:
                return dict(immediate_duplicate)

            if explicit_quiet is not None:
                self._groups.set(
                    session_id,
                    key,
                    explicit_quiet,
                    now,
                )
            quiet = (
                explicit_quiet
                if explicit_quiet is not None
                else self._groups.get(session_id, key)
            )
            if quiet <= 0:
                delivery_id, extra = await self._submit_zero_locked(
                    text=text,
                    text_sha256=text_sha256,
                    session_id=session_id,
                    batch_key=key,
                    idempotency_key=idempotency_key,
                    idempotency_hash=idempotency_hash,
                    now=now,
                )
                self._condition.notify_all()
            else:
                effective_max_wait = (
                    default_batch_max_wait_seconds(quiet)
                    if max_wait is None
                    else max_wait
                )
                delivery_id = None
                extra = None
            open_record = self._store.open_batch(session_id, key)
            if quiet > 0 and open_record is not None:
                _, _, existing_expected = self._effective_open_window(
                    open_record
                )
                if existing_expected <= now:
                    open_record = await self._begin_flush_locked(
                        open_record,
                        now,
                    )
                    try:
                        await self._enqueue_batch_locked(open_record)
                    except (McpQueueFull, McpDeliveryError):
                        pass
                    open_record = None
            if (
                quiet > 0
                and open_record is not None
                and self._would_exceed_limit(
                    open_record,
                    text,
                )
            ):
                open_record = await self._begin_flush_locked(
                    open_record,
                    now,
                )
                try:
                    await self._enqueue_batch_locked(open_record)
                except (McpQueueFull, McpDeliveryError):
                    pass
                open_record = None

            if quiet > 0:
                if open_record is None:
                    if len(self._store.records) >= self._store.max_records:
                        raise McpQueueFull(
                            "MCP batch record limit reached; retry after completed records expire"
                        )
                    record = self._new_batch_locked(
                        text=text,
                        text_sha256=text_sha256,
                        session_id=session_id,
                        batch_key=key,
                        idempotency_hash=idempotency_hash,
                        quiet_seconds=quiet,
                        max_wait_seconds=effective_max_wait,
                        now=now,
                    )
                    try:
                        self._store.put(record)
                    except OSError as exc:
                        raise McpDeliveryError(
                            "MCP batch record could not be persisted"
                        ) from exc
                    self._store.add_memory(record)
                else:
                    record = self._append_message_locked(
                        open_record,
                        text=text,
                        text_sha256=text_sha256,
                        idempotency_hash=idempotency_hash,
                        quiet_seconds=quiet,
                        now=now,
                    )
                    try:
                        self._store.put(record)
                    except OSError as exc:
                        raise McpDeliveryError(
                            "MCP batch record could not be persisted"
                        ) from exc
                    self._store.replace_memory(record)

                count = len(record["messages"])
                total_chars = len(self._combined_text(record))
                should_flush = (
                    count >= self._max_messages
                    or total_chars >= self._max_chars
                    or now >= float(record["max_wait_deadline"])
                )
                if should_flush:
                    record = await self._begin_flush_locked(record, now)
                    try:
                        await self._enqueue_batch_locked(record)
                    except (McpQueueFull, McpDeliveryError):
                        pass
                    else:
                        record = self._store.records[str(record["batch_id"])]
                self._condition.notify_all()
                return self._batch_info(record)
        if quiet > 0:
            raise AssertionError("batched path returned without a result")
        assert delivery_id is not None and extra is not None
        result = await self._delivery.wait_for_result(
            delivery_id,
            timeout_s=self._request_timeout_s,
        )
        result = dict(result)
        result.update(extra)
        return result

    async def submit_batched(
        self,
        *,
        text: str,
        session_id: str,
        idempotency_key: Optional[str],
        batch_quiet_seconds: float,
        batch_key: str,
        batch_max_wait_seconds: Optional[float],
    ) -> Dict[str, Any]:
        quiet = validate_batch_quiet_seconds(batch_quiet_seconds)
        if quiet <= 0:
            raise ValueError("batch_quiet_seconds must be positive")
        return await self.submit_message(
            text=text,
            session_id=session_id,
            idempotency_key=idempotency_key,
            batch_quiet_seconds=quiet,
            batch_key=batch_key,
            batch_max_wait_seconds=batch_max_wait_seconds,
        )

    async def submit_immediate(
        self,
        *,
        text: str,
        session_id: str,
        idempotency_key: Optional[str],
        batch_key: str,
    ) -> Dict[str, Any]:
        return await self.submit_message(
            text=text,
            session_id=session_id,
            idempotency_key=idempotency_key,
            batch_quiet_seconds=0.0,
            batch_key=batch_key,
            batch_max_wait_seconds=None,
        )

    async def flush(
        self,
        *,
        session_id: str,
        batch_key: str,
    ) -> Dict[str, Any]:
        key = validate_batch_key(batch_key)
        now = self._clock()
        async with self._condition:
            self._prune_expired_locked(now)
            records = self._store.group_records(session_id, key)
            open_record = next(
                (
                    record
                    for record in records
                    if record.get("state") == "open"
                ),
                None,
            )
            if open_record is not None:
                await self._begin_flush_locked(open_record, now)
            pending = [
                record
                for record in self._store.group_records(session_id, key)
                if record.get("state") == "flushing"
            ]
            if not pending:
                return {
                    "status": "empty",
                    "flushed": False,
                    "batch_id": None,
                    "message_count": 0,
                    "total_chars": 0,
                    "session_id": session_id,
                    "batch_key": key,
                }
            target_batch_id: Optional[str] = None
            target_delivery_id: Optional[str] = None
            target_count = 0
            target_chars = 0
            for record in pending:
                flushed = await self._enqueue_batch_locked(record)
                target_batch_id = str(record["batch_id"])
                target_delivery_id = str(flushed["delivery_id"])
                target_count = int(flushed["message_count"])
                target_chars = int(flushed["total_chars"])
            self._condition.notify_all()
        result = await self._delivery.wait_for_result(
            str(target_delivery_id),
            timeout_s=self._request_timeout_s,
        )
        merged = dict(result)
        merged.update(
            {
                "flushed": True,
                "batch_id": target_batch_id,
                "message_count": target_count,
                "total_chars": target_chars,
                "batch_key": key,
            }
        )
        return merged

    async def set_batch_window(
        self,
        *,
        session_id: str,
        batch_key: str,
        quiet_seconds: float,
    ) -> Dict[str, Any]:
        quiet = validate_batch_quiet_seconds(quiet_seconds)
        key = validate_batch_key(batch_key)
        now = self._clock()
        wait_delivery_id: Optional[str] = None
        wait_extra: Optional[Dict[str, Any]] = None
        async with self._condition:
            self._prune_expired_locked(now)
            self._groups.set(session_id, key, quiet, now)
            open_record = self._store.open_batch(session_id, key)
            if quiet == 0.0:
                target_batch_id = (
                    str(open_record["batch_id"])
                    if open_record is not None
                    else None
                )
                flushed = await self._flush_group_locked(
                    session_id,
                    key,
                    now,
                )
                if not flushed:
                    self._condition.notify_all()
                    return {
                        "status": "empty",
                        "quiet_seconds": 0.0,
                        "message_count": 0,
                        "total_chars": 0,
                        "expected_flush_at": None,
                        "session_id": session_id,
                        "batch_key": key,
                        "flushed": False,
                    }
                target = next(
                    (
                        item
                        for item in flushed
                        if item.get("batch_id") == target_batch_id
                    ),
                    flushed[-1],
                )
                target_batch_id = str(target["batch_id"])
                record = self._store.records[target_batch_id]
                wait_delivery_id = str(target["delivery_id"])
                wait_extra = {
                    "quiet_seconds": 0.0,
                    "batch_id": target_batch_id,
                    "flushed_batch_id": target_batch_id,
                    "message_count": len(record.get("messages", [])),
                    "total_chars": int(record.get("total_chars") or 0),
                    "expected_flush_at": None,
                    "flushed": True,
                }
                self._condition.notify_all()
            elif open_record is None:
                self._condition.notify_all()
                return {
                    "status": "configured",
                    "quiet_seconds": quiet,
                    "message_count": 0,
                    "total_chars": 0,
                    "expected_flush_at": None,
                    "session_id": session_id,
                    "batch_key": key,
                    "flushed": False,
                }
            else:
                messages = open_record.get("messages", [])
                last_message = messages[-1] if messages else {}
                last_received = float(last_message.get("received_at") or now)
                quiet_deadline = last_received + quiet
                expected = min(
                    quiet_deadline,
                    float(open_record["max_wait_deadline"]),
                )
                updated = self._store._copy_record(open_record)
                updated["quiet_seconds"] = quiet
                updated["quiet_deadline"] = quiet_deadline
                updated["expected_flush_at"] = expected
                updated["updated_at"] = now
                try:
                    self._store.put(updated)
                except OSError as exc:
                    raise McpDeliveryError(
                        "MCP batch window could not be persisted"
                    ) from exc
                self._store.replace_memory(updated)
                count = len(updated.get("messages", []))
                total_chars = int(updated.get("total_chars") or 0)
                if now >= expected:
                    target_batch_id = str(updated["batch_id"])
                    flushing = await self._begin_flush_locked(
                        updated,
                        now,
                    )
                    flushed = await self._flush_group_locked(
                        session_id,
                        key,
                        now,
                    )
                    target = next(
                        (
                            item
                            for item in flushed
                            if item.get("batch_id") == target_batch_id
                        ),
                        None,
                    )
                    if target is None:
                        raise McpDeliveryError(
                            "MCP batch delivery record is missing after flush"
                        )
                    wait_delivery_id = str(target["delivery_id"])
                    wait_extra = {
                        "quiet_seconds": quiet,
                        "batch_id": target_batch_id,
                        "flushed_batch_id": target_batch_id,
                        "message_count": len(flushing.get("messages", [])),
                        "total_chars": total_chars,
                        "quiet_deadline": quiet_deadline,
                        "max_wait_deadline": updated.get("max_wait_deadline"),
                        "expected_flush_at": expected,
                        "flushed": True,
                    }
                    self._condition.notify_all()
                else:
                    self._condition.notify_all()
                    return {
                        "status": "configured",
                        "quiet_seconds": quiet,
                        "batch_id": updated["batch_id"],
                        "batch_state": "open",
                        "message_count": count,
                        "total_chars": total_chars,
                        "quiet_deadline": quiet_deadline,
                        "max_wait_deadline": updated.get("max_wait_deadline"),
                        "expected_flush_at": expected,
                        "session_id": session_id,
                        "batch_key": key,
                        "flushed": False,
                    }
        if wait_delivery_id is None or wait_extra is None:
            raise AssertionError("batch window change returned without a result")
        result = await self._delivery.wait_for_result(
            wait_delivery_id,
            timeout_s=self._request_timeout_s,
        )
        merged = dict(result)
        merged.update(wait_extra)
        return merged

    def _validate_text(self, text: str) -> None:
        if not isinstance(text, str) or not text.strip():
            raise ValueError("text must not be empty")
        if len(text) > self._max_chars:
            raise ValueError("text exceeds the configured batch character limit")

    def _prune_expired_locked(self, now: float) -> None:
        if now < self._next_prune_at:
            return
        removed = self._store.prune_expired(now)
        if removed:
            log.info("MCP pruned %d expired batch records", removed)
        self._next_prune_at = now + 60.0

    def _batch_idempotency_locked(
        self,
        *,
        text_sha256: str,
        session_id: str,
        batch_key: str,
        idempotency_hash: Optional[str],
    ) -> Optional[Dict[str, Any]]:
        if idempotency_hash is None:
            return None
        batch_id = self._store.by_idempotency.get(idempotency_hash)
        if batch_id is None:
            return None
        record = self._store.records.get(batch_id)
        if record is None:
            self._store.by_idempotency.pop(idempotency_hash, None)
            return None
        message = next(
            (
                item
                for item in record.get("messages", [])
                if item.get("idempotency_hash") == idempotency_hash
            ),
            None,
        )
        if (
            message is None
            or record.get("session_id") != session_id
            or record.get("batch_key") != batch_key
            or message.get("text_sha256") != text_sha256
        ):
            raise McpIdempotencyConflict(
                "idempotency_key was already used with different content"
            )
        return record

    def _would_exceed_limit(
        self,
        record: Mapping[str, Any],
        text: str,
    ) -> bool:
        messages = record.get("messages", [])
        if len(messages) + 1 > self._max_messages:
            return True
        combined = "\n\n".join(
            [str(message.get("text") or "") for message in messages]
            + [text]
        )
        return len(combined) > self._max_chars

    def _new_batch_locked(
        self,
        *,
        text: str,
        text_sha256: str,
        session_id: str,
        batch_key: str,
        idempotency_hash: Optional[str],
        quiet_seconds: float,
        max_wait_seconds: float,
        now: float,
    ) -> Dict[str, Any]:
        quiet_deadline = now + quiet_seconds
        max_wait_deadline = now + max_wait_seconds
        return {
            "batch_id": "b" + uuid.uuid4().hex,
            "state": "open",
            "session_id": session_id,
            "batch_key": batch_key,
            "messages": [
                {
                    "text": text,
                    "text_sha256": text_sha256,
                    "idempotency_hash": idempotency_hash,
                    "received_at": now,
                }
            ],
            "created_at": now,
            "updated_at": now,
            "quiet_seconds": quiet_seconds,
            "max_wait_seconds": max_wait_seconds,
            "quiet_deadline": quiet_deadline,
            "max_wait_deadline": max_wait_deadline,
            "expected_flush_at": min(
                quiet_deadline,
                max_wait_deadline,
            ),
            "total_chars": len(text),
            "flush_attempts": 0,
            "next_flush_attempt_at": None,
            "delivery_id": None,
            "completed_at": None,
            "last_error": None,
        }

    def _append_message_locked(
        self,
        record: Mapping[str, Any],
        *,
        text: str,
        text_sha256: str,
        idempotency_hash: Optional[str],
        quiet_seconds: float,
        now: float,
    ) -> Dict[str, Any]:
        updated = self._store._copy_record(record)
        updated["messages"].append(
            {
                "text": text,
                "text_sha256": text_sha256,
                "idempotency_hash": idempotency_hash,
                "received_at": now,
            }
        )
        updated["quiet_seconds"] = quiet_seconds
        updated["quiet_deadline"] = now + quiet_seconds
        updated["updated_at"] = now
        updated["expected_flush_at"] = min(
            float(updated["quiet_deadline"]),
            float(updated["max_wait_deadline"]),
        )
        updated["total_chars"] = len(self._combined_text(updated))
        return updated

    async def _begin_flush_locked(
        self,
        record: Mapping[str, Any],
        now: float,
    ) -> Dict[str, Any]:
        if record.get("state") == "closed":
            raise McpDeliveryError("MCP batch is already closed")
        updated = self._store._copy_record(record)
        if updated.get("state") != "flushing":
            updated["state"] = "flushing"
            updated["updated_at"] = now
            updated["next_flush_attempt_at"] = now
            try:
                self._store.put(updated)
            except OSError as exc:
                raise McpDeliveryError(
                    "MCP batch state could not be persisted"
                ) from exc
            self._store.replace_memory(updated)
        return updated

    async def _enqueue_batch_locked(
        self,
        record: Mapping[str, Any],
    ) -> Dict[str, Any]:
        batch_id = str(record["batch_id"])
        messages = record.get("messages", [])
        message_count = len(messages)
        combined = self._combined_text(record)
        total_chars = len(combined)
        started = time.monotonic()
        try:
            queued = await self._delivery.enqueue(
                text=combined,
                session_id=str(record["session_id"]),
                idempotency_key=batch_id,
            )
        except (McpQueueFull, McpDeliveryError) as exc:
            self._schedule_retry_locked(
                record,
                self._error_code(exc),
                self._clock(),
            )
            log.warning(
                "MCP batch flush deferred "
                "(batch_id=%s, message_count=%d, total_chars=%d, "
                "result=%s, elapsed_ms=%d)",
                batch_id,
                message_count,
                total_chars,
                self._error_code(exc),
                max(0, int((time.monotonic() - started) * 1000)),
            )
            raise
        now = self._clock()
        closed = self._store._copy_record(record)
        closed["state"] = "closed"
        closed["delivery_id"] = queued.get("delivery_id")
        closed["completed_at"] = now
        closed["updated_at"] = now
        closed["next_flush_attempt_at"] = None
        closed["last_error"] = None
        for message in closed["messages"]:
            message.pop("text", None)
        try:
            self._store.put(closed)
        except OSError as exc:
            self._schedule_retry_locked(
                record,
                "batch_state_persist_failed",
                now,
            )
            log.warning(
                "MCP batch closed state could not be persisted "
                "(batch_id=%s, message_count=%d, total_chars=%d, "
                "result=ambiguous, elapsed_ms=%d, error=%s)",
                batch_id,
                message_count,
                total_chars,
                max(0, int((time.monotonic() - started) * 1000)),
                type(exc).__name__,
            )
        else:
            self._store.replace_memory(closed)
            log.info(
                "MCP batch flushed "
                "(batch_id=%s, message_count=%d, total_chars=%d, "
                "result=%s, elapsed_ms=%d)",
                batch_id,
                message_count,
                total_chars,
                queued.get("status"),
                max(0, int((time.monotonic() - started) * 1000)),
            )
        return {
            "batch_id": batch_id,
            "delivery_id": queued.get("delivery_id"),
            "message_count": message_count,
            "total_chars": total_chars,
        }

    async def _flush_group_locked(
        self,
        session_id: str,
        batch_key: str,
        now: float,
    ) -> List[Dict[str, Any]]:
        open_record = self._store.open_batch(session_id, batch_key)
        if open_record is not None:
            await self._begin_flush_locked(open_record, now)
        pending = [
            record
            for record in self._store.group_records(session_id, batch_key)
            if record.get("state") == "flushing"
        ]
        flushed: List[Dict[str, Any]] = []
        for record in pending:
            result = await self._enqueue_batch_locked(record)
            flushed.append(dict(result))
        return flushed

    async def _submit_zero_locked(
        self,
        *,
        text: str,
        text_sha256: str,
        session_id: str,
        batch_key: str,
        idempotency_key: Optional[str],
        idempotency_hash: Optional[str],
        now: float,
    ) -> Tuple[str, Dict[str, Any]]:
        open_record = self._store.open_batch(session_id, batch_key)
        if open_record is not None:
            record = self._append_message_locked(
                open_record,
                text=text,
                text_sha256=text_sha256,
                idempotency_hash=idempotency_hash,
                quiet_seconds=0.0,
                now=now,
            )
            try:
                self._store.put(record)
            except OSError as exc:
                raise McpDeliveryError(
                    "MCP batch record could not be persisted"
                ) from exc
            self._store.replace_memory(record)
            combined = self._combined_text(record)
            record = await self._begin_flush_locked(record, now)
            flushed = await self._flush_group_locked(
                session_id,
                batch_key,
                now,
            )
            target = next(
                (
                    item
                    for item in flushed
                    if item.get("batch_id") == record["batch_id"]
                ),
                None,
            )
            if target is None or target.get("delivery_id") is None:
                raise McpDeliveryError(
                    "MCP batch delivery record is missing after flush"
                )
            return str(target["delivery_id"]), {
                "quiet_seconds": 0.0,
                "batch_id": record["batch_id"],
                "flushed_batch_id": record["batch_id"],
                "message_count": len(record["messages"]),
                "total_chars": len(combined),
                "expected_flush_at": None,
                "flushed": True,
            }

        flushed = await self._flush_group_locked(
            session_id,
            batch_key,
            now,
        )
        queued = await self._delivery.enqueue(
            text=text,
            session_id=session_id,
            idempotency_key=idempotency_key,
        )
        extra: Dict[str, Any] = {}
        if flushed:
            extra["flushed_batch_id"] = flushed[-1]["batch_id"]
        return str(queued["delivery_id"]), extra

    def _schedule_retry_locked(
        self,
        record: Mapping[str, Any],
        error_code: str,
        now: float,
    ) -> None:
        updated = self._store._copy_record(record)
        updated["state"] = "flushing"
        attempts = int(updated.get("flush_attempts") or 0) + 1
        delay = min(
            self._retry_base_s * (2 ** max(0, attempts - 1)),
            self._retry_max_s,
        )
        updated["flush_attempts"] = attempts
        updated["last_error"] = error_code
        updated["updated_at"] = now
        updated["next_flush_attempt_at"] = now + delay
        try:
            self._store.put(updated)
        except OSError as exc:
            log.warning(
                "MCP batch retry state could not be persisted "
                "(batch_id=%s, error=%s)",
                str(updated.get("batch_id") or ""),
                type(exc).__name__,
            )
        self._store.replace_memory(updated)

    @staticmethod
    def _error_code(error: Exception) -> str:
        if isinstance(error, McpQueueFull):
            return "delivery_queue_full"
        return "delivery_state_error"

    def _effective_open_window(
        self,
        record: Mapping[str, Any],
    ) -> Tuple[float, float, float]:
        messages = record.get("messages", [])
        last_message = messages[-1] if messages else {}
        last_received = float(
            last_message.get("received_at")
            or record.get("created_at")
            or 0.0
        )
        setting = self._groups.get(
            str(record.get("session_id") or ""),
            str(record.get("batch_key") or ""),
        )
        quiet_deadline = (
            last_received + setting
            if setting > 0
            else last_received
        )
        expected = min(
            quiet_deadline,
            float(record.get("max_wait_deadline") or quiet_deadline),
        )
        return setting, quiet_deadline, expected

    @staticmethod
    def _combined_text(record: Mapping[str, Any]) -> str:
        parts: List[str] = []
        for message in record.get("messages", []):
            text = message.get("text")
            if not isinstance(text, str) or not text:
                raise McpDeliveryError(
                    "MCP batch text is unavailable for flushing"
                )
            parts.append(text)
        return "\n\n".join(parts)

    def _batch_info(self, record: Mapping[str, Any]) -> Dict[str, Any]:
        messages = record.get("messages", [])
        stored_total = record.get("total_chars")
        total_chars = int(stored_total) if _is_number(stored_total) else 0
        if record.get("state") == "open":
            quiet_seconds, quiet_deadline, expected_flush_at = (
                self._effective_open_window(record)
            )
        else:
            quiet_seconds = self._groups.get(
                str(record.get("session_id") or ""),
                str(record.get("batch_key") or ""),
            )
            quiet_deadline = record.get("quiet_deadline")
            expected_flush_at = record.get("expected_flush_at")
        return {
            "status": "batched",
            "batch_id": record.get("batch_id"),
            "message_count": len(messages),
            "total_chars": total_chars,
            "session_id": record.get("session_id"),
            "batch_key": record.get("batch_key"),
            "batch_state": record.get("state"),
            "quiet_seconds": quiet_seconds,
            "expected_flush_at": expected_flush_at,
            "quiet_deadline": quiet_deadline,
            "max_wait_deadline": record.get("max_wait_deadline"),
            "delivery_id": record.get("delivery_id"),
        }

    async def _scheduler_loop(self) -> None:
        while not self._stop_requested:
            try:
                async with self._condition:
                    if self._stop_requested:
                        break
                    now = self._clock()
                    self._prune_expired_locked(now)
                    candidate = self._due_batch_locked(now)
                    if candidate is not None:
                        if candidate.get("state") == "open":
                            quiet, quiet_deadline, expected = (
                                self._effective_open_window(candidate)
                            )
                            candidate = self._store._copy_record(candidate)
                            candidate["quiet_seconds"] = quiet
                            candidate["quiet_deadline"] = quiet_deadline
                            candidate["expected_flush_at"] = expected
                            candidate = await self._begin_flush_locked(
                                candidate,
                                now,
                            )
                        try:
                            await self._enqueue_batch_locked(candidate)
                        except (McpQueueFull, McpDeliveryError):
                            pass
                        self._condition.notify_all()
                        continue
                    delay = self._next_wakeup_delay_locked(now)
                    try:
                        if delay is None:
                            await self._condition.wait()
                        else:
                            await asyncio.wait_for(
                                self._condition.wait(),
                                timeout=max(0.01, min(delay, 60.0)),
                            )
                    except asyncio.TimeoutError:
                        pass
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.warning(
                    "MCP batch scheduler failed (error=%s)",
                    type(exc).__name__,
                )
                await asyncio.sleep(1.0)

    def _due_batch_locked(self, now: float) -> Optional[Dict[str, Any]]:
        candidates: List[Dict[str, Any]] = []
        for record in self._store.records.values():
            if record.get("state") == "open":
                _, _, expected = self._effective_open_window(record)
                if expected <= now:
                    candidates.append(record)
            elif record.get("state") == "flushing":
                next_attempt = record.get(
                    "next_flush_attempt_at",
                    record.get("updated_at"),
                )
                if _is_number(next_attempt) and float(next_attempt) <= now:
                    candidates.append(record)
        if not candidates:
            return None
        return min(
            candidates,
            key=lambda record: (
                float(record.get("created_at") or 0),
                str(record.get("batch_id") or ""),
            ),
        )

    def _next_wakeup_delay_locked(self, now: float) -> Optional[float]:
        deadlines: List[float] = []
        for record in self._store.records.values():
            if record.get("state") == "open":
                _, _, value = self._effective_open_window(record)
            elif record.get("state") == "flushing":
                value = record.get(
                    "next_flush_attempt_at",
                    record.get("updated_at"),
                )
            else:
                continue
            if _is_number(value):
                deadlines.append(float(value))
        if not deadlines:
            return None
        return max(0.0, min(deadlines) - now)
