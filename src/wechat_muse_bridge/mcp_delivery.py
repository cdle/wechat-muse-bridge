"""Durable, bounded delivery queue for authenticated MCP send requests."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import logging
import re
import time
import uuid
from pathlib import Path
from typing import Any, Callable, Dict, Mapping, Optional

from .muse_client import (
    MuseSendRejected,
    MuseSendUncertain,
    MuseUnavailable,
    MuseValidationError,
)
from .storage import (
    StateError,
    atomic_write_json,
    ensure_private_dir,
    read_json,
)

log = logging.getLogger(__name__)

MAX_IDEMPOTENCY_KEY_CHARS = 200
OFFLINE_RETRY_S = 2.0
DEFAULT_RETRY_BASE_S = 2.0
DEFAULT_RETRY_MAX_S = 60.0
TERMINAL_STATES = frozenset({"delivered", "ambiguous"})
VALID_STATES = frozenset({"queued", "sending", "delivered", "ambiguous"})
UUID_RE = re.compile(
    r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-"
    r"[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
)
RECORD_ID_RE = re.compile(r"d[0-9a-f]{32}")
SHA256_RE = re.compile(r"[0-9a-f]{64}")


class McpDeliveryError(StateError):
    pass


class McpIdempotencyConflict(McpDeliveryError):
    pass


class McpQueueFull(McpDeliveryError):
    pass


class _StorageTransient(RuntimeError):
    pass


def normalize_session_id(value: Any) -> str:
    if not isinstance(value, str) or not UUID_RE.fullmatch(value):
        raise ValueError("session_id must be a UUID")
    return str(uuid.UUID(value))


def _text_digest(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _idempotency_digest(key: str) -> str:
    return hashlib.sha256(key.encode("utf-8")).hexdigest()


def _safe_error_code(error: Exception) -> str:
    if isinstance(error, MuseSendRejected):
        status = getattr(error, "status", None)
        if isinstance(status, int) and not isinstance(status, bool):
            return f"muse_rejected_{status}"
        return "muse_rejected"
    if isinstance(error, MuseUnavailable):
        return "channel_unavailable"
    if isinstance(error, MuseSendUncertain):
        return "send_outcome_unknown"
    if isinstance(error, MuseValidationError):
        return "validation_failed"
    return "unexpected_error"


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


class McpDeliveryStore:
    """One private file per delivery so an in-flight send cannot be overwritten."""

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
        self.recovered_ambiguous = 0
        self._load()

    def _path(self, record_id: str) -> Path:
        if not RECORD_ID_RE.fullmatch(record_id):
            raise ValueError("invalid MCP delivery record id")
        return self.root / f"{record_id}.json"

    @staticmethod
    def _valid_record(value: Any) -> bool:
        if not isinstance(value, dict):
            return False
        record_id = value.get("id")
        state = value.get("state")
        session_id = value.get("session_id")
        text_sha256 = value.get("text_sha256")
        if (
            not isinstance(record_id, str)
            or not RECORD_ID_RE.fullmatch(record_id)
            or state not in VALID_STATES
            or not isinstance(session_id, str)
            or not session_id
            or not isinstance(text_sha256, str)
            or not SHA256_RE.fullmatch(text_sha256)
        ):
            return False
        idempotency_hash = value.get("idempotency_hash")
        if idempotency_hash is not None and (
            not isinstance(idempotency_hash, str)
            or not SHA256_RE.fullmatch(idempotency_hash)
        ):
            return False
        if state in {"queued", "sending"}:
            text = value.get("text")
            if not isinstance(text, str) or not text:
                return False
        if not _is_number(value.get("created_at")) or not _is_number(
            value.get("updated_at")
        ):
            return False
        if not _is_number(value.get("next_attempt_at")):
            return False
        last_attempt_at = value.get("last_attempt_at")
        if last_attempt_at is not None and not _is_number(last_attempt_at):
            return False
        completed_at = value.get("completed_at")
        if completed_at is not None and not _is_number(completed_at):
            return False
        attempts = value.get("attempts")
        if (
            not isinstance(attempts, int)
            or isinstance(attempts, bool)
            or attempts < 0
        ):
            return False
        return True

    def _load(self) -> None:
        for path in sorted(self.root.glob("*.json")):
            try:
                item = read_json(path, None)
            except StateError as exc:
                log.warning(
                    "MCP delivery record could not be read "
                    "(record=%s, error=%s); skipping",
                    path.name,
                    type(exc).__name__,
                )
                continue
            if (
                not self._valid_record(item)
                or str(item.get("id")) != path.stem
            ):
                log.warning(
                    "MCP delivery record is invalid (record=%s); skipping",
                    path.name,
                )
                continue
            record = dict(item)
            if record["state"] == "sending":
                record["state"] = "ambiguous"
                record["last_error"] = "process_interrupted_while_sending"
                record["completed_at"] = time.time()
                record.pop("text", None)
                self.recovered_ambiguous += 1
                with contextlib.suppress(OSError):
                    self._write(record)
            elif record["state"] in TERMINAL_STATES:
                record.pop("text", None)
                with contextlib.suppress(OSError):
                    self._write(record)
            self.records[str(record["id"])] = record
            idempotency_hash = record.get("idempotency_hash")
            if isinstance(idempotency_hash, str):
                self.by_idempotency[idempotency_hash] = str(record["id"])
        self.prune_expired(time.time())

    def _write(self, record: Mapping[str, Any]) -> None:
        atomic_write_json(self._path(str(record["id"])), dict(record))

    def put(self, record: Mapping[str, Any]) -> None:
        self._write(record)

    def delete(self, record_id: str) -> None:
        with contextlib.suppress(FileNotFoundError):
            self._path(record_id).unlink()

    def prune_expired(self, now: float) -> int:
        cutoff = now - self.terminal_ttl_s
        removed = 0
        for record_id, record in list(self.records.items()):
            if record.get("state") not in TERMINAL_STATES:
                continue
            completed_at = record.get("completed_at", 0)
            if not isinstance(completed_at, (int, float)) or isinstance(
                completed_at, bool
            ):
                continue
            if float(completed_at) > cutoff:
                continue
            try:
                self.delete(record_id)
            except OSError as exc:
                log.warning(
                    "MCP expired delivery record could not be removed "
                    "(record=%s, error=%s)",
                    record_id,
                    type(exc).__name__,
                )
                continue
            self.records.pop(record_id, None)
            idempotency_hash = record.get("idempotency_hash")
            if (
                isinstance(idempotency_hash, str)
                and self.by_idempotency.get(idempotency_hash) == record_id
            ):
                self.by_idempotency.pop(idempotency_hash, None)
            removed += 1
        return removed

    def counts(self) -> Dict[str, int]:
        result = {"queued": 0, "sending": 0, "delivered": 0, "ambiguous": 0}
        for record in self.records.values():
            state = str(record.get("state") or "")
            if state in result:
                result[state] += 1
        return result


class McpDeliveryService:
    def __init__(
        self,
        *,
        muse: Any,
        store: McpDeliveryStore,
        request_timeout_s: float,
        max_attempts: int,
        default_session_id: Optional[str] = None,
        on_default_session_send: Optional[Callable[[], None]] = None,
        retry_base_s: float = DEFAULT_RETRY_BASE_S,
        retry_max_s: float = DEFAULT_RETRY_MAX_S,
        offline_retry_s: float = OFFLINE_RETRY_S,
        clock: Callable[[], float] = time.time,
    ) -> None:
        if request_timeout_s <= 0:
            raise ValueError("request_timeout_s must be positive")
        if max_attempts < 1:
            raise ValueError("max_attempts must be positive")
        if retry_base_s <= 0 or retry_max_s < retry_base_s:
            raise ValueError("delivery retry intervals are invalid")
        if offline_retry_s <= 0:
            raise ValueError("offline_retry_s must be positive")
        self._muse = muse
        self._store = store
        self._request_timeout_s = float(request_timeout_s)
        self._max_attempts = max_attempts
        self._default_session_id = default_session_id
        self._on_default_session_send = on_default_session_send
        self._retry_base_s = float(retry_base_s)
        self._retry_max_s = float(retry_max_s)
        self._offline_retry_s = float(offline_retry_s)
        self._clock = clock
        self._condition = asyncio.Condition()
        self._worker: Optional[asyncio.Task] = None
        self._stop_requested = False
        self._next_prune_at = self._clock() + 60.0
        created_values = [
            float(record.get("created_at"))
            for record in store.records.values()
            if isinstance(record.get("created_at"), (int, float))
            and not isinstance(record.get("created_at"), bool)
        ]
        self._last_created_at = max(created_values) if created_values else None
        if store.recovered_ambiguous:
            log.warning(
                "MCP recovered %d interrupted send as ambiguous; "
                "they will not be retried",
                store.recovered_ambiguous,
            )

    async def start(self) -> None:
        if self._worker is not None:
            return
        if self._stop_requested:
            raise RuntimeError("MCP delivery service has been stopped")
        self._worker = asyncio.create_task(
            self._worker_loop(),
            name="mcp-delivery-worker",
        )

    async def stop(self, timeout: float = 10.0) -> None:
        self._stop_requested = True
        async with self._condition:
            self._condition.notify_all()
        worker = self._worker
        if worker is None:
            return
        try:
            await asyncio.wait_for(worker, timeout=timeout)
        except asyncio.TimeoutError:
            worker.cancel()
            await asyncio.gather(worker, return_exceptions=True)
        self._worker = None

    @staticmethod
    def _result(record: Mapping[str, Any]) -> Dict[str, Any]:
        state = str(record.get("state") or "queued")
        status = "queued" if state in {"queued", "sending"} else state
        return {
            "delivered": state == "delivered",
            "status": status,
            "channel": record.get("channel"),
            "session_id": record.get("session_id"),
            "message_id": record.get("message_id"),
            "delivery_id": record.get("id"),
        }

    def stats(self) -> Dict[str, Any]:
        counts = self._store.counts()
        total = len(self._store.records)
        now = self._clock()
        queued_times = [
            float(record.get("created_at") or 0)
            for record in self._store.records.values()
            if record.get("state") == "queued"
        ]
        oldest_age = (
            max(0.0, now - min(queued_times)) if queued_times else 0.0
        )
        return {
            "mcp_delivery_queued": counts["queued"],
            "mcp_delivery_sending": counts["sending"],
            "mcp_delivery_delivered": counts["delivered"],
            "mcp_delivery_ambiguous": counts["ambiguous"],
            "mcp_delivery_limit": self._store.max_records,
            "mcp_delivery_remaining": max(
                0, self._store.max_records - total
            ),
            "mcp_delivery_oldest_queued_age_s": round(oldest_age, 3),
            "mcp_delivery_worker_running": bool(
                self._worker is not None and not self._worker.done()
            ),
        }

    async def submit(
        self,
        *,
        text: str,
        session_id: str,
        idempotency_key: Optional[str],
    ) -> Dict[str, Any]:
        queued = await self.enqueue(
            text=text,
            session_id=session_id,
            idempotency_key=idempotency_key,
        )
        if queued.get("status") in TERMINAL_STATES:
            return queued
        return await self.wait_for_result(
            str(queued["delivery_id"]),
            timeout_s=self._request_timeout_s,
        )

    async def lookup_idempotency(
        self,
        *,
        text: str,
        session_id: str,
        idempotency_key: Optional[str],
    ) -> Optional[Dict[str, Any]]:
        if idempotency_key is None:
            return None
        self._validate_delivery_input(
            text=text,
            session_id=session_id,
            idempotency_key=idempotency_key,
        )
        text_sha256 = _text_digest(text)
        idempotency_hash = _idempotency_digest(idempotency_key)
        now = self._clock()
        async with self._condition:
            self._prune_expired_locked(now)
            record = self._idempotent_record_locked(
                idempotency_hash=idempotency_hash,
                text_sha256=text_sha256,
                session_id=session_id,
            )
            return self._result(record) if record is not None else None

    async def enqueue(
        self,
        *,
        text: str,
        session_id: str,
        idempotency_key: Optional[str],
    ) -> Dict[str, Any]:
        self._validate_delivery_input(
            text=text,
            session_id=session_id,
            idempotency_key=idempotency_key,
        )
        clock_now = self._clock()
        text_sha256 = _text_digest(text)
        idempotency_hash = (
            _idempotency_digest(idempotency_key)
            if idempotency_key is not None
            else None
        )
        async with self._condition:
            self._prune_expired_locked(clock_now)
            if idempotency_hash is not None:
                existing = self._idempotent_record_locked(
                    idempotency_hash=idempotency_hash,
                    text_sha256=text_sha256,
                    session_id=session_id,
                )
                if existing is not None:
                    self._condition.notify_all()
                    return self._result(existing)
            if len(self._store.records) >= self._store.max_records:
                raise McpQueueFull(
                    "MCP delivery record limit reached; retry after completed records expire"
                )
            now = clock_now
            if (
                self._last_created_at is not None
                and now <= self._last_created_at
            ):
                now = self._last_created_at + 0.000001
            self._last_created_at = now
            record_id = "d" + uuid.uuid4().hex
            record = {
                "id": record_id,
                "state": "queued",
                "session_id": session_id,
                "text": text,
                "text_sha256": text_sha256,
                "idempotency_hash": idempotency_hash,
                "attempts": 0,
                "last_attempt_at": None,
                "next_attempt_at": clock_now,
                "created_at": now,
                "updated_at": now,
                "completed_at": None,
                "channel": None,
                "message_id": None,
                "last_error": None,
            }
            try:
                self._store.put(record)
            except OSError as exc:
                raise McpDeliveryError(
                    "MCP delivery record could not be persisted"
                ) from exc
            self._store.records[record_id] = record
            if idempotency_hash is not None:
                self._store.by_idempotency[idempotency_hash] = record_id
            self._condition.notify_all()
            return self._result(record)

    async def wait_for_result(
        self,
        delivery_id: str,
        *,
        timeout_s: Optional[float] = None,
    ) -> Dict[str, Any]:
        return await self._wait_for_result(
            delivery_id,
            timeout_s=(
                self._request_timeout_s
                if timeout_s is None
                else timeout_s
            ),
        )

    async def current_result(
        self,
        delivery_id: str,
    ) -> Optional[Dict[str, Any]]:
        async with self._condition:
            record = self._store.records.get(delivery_id)
            return self._result(record) if record is not None else None

    @staticmethod
    def _validate_delivery_input(
        *,
        text: str,
        session_id: str,
        idempotency_key: Optional[str],
    ) -> None:
        if not isinstance(text, str) or not text.strip():
            raise ValueError("text must not be empty")
        if idempotency_key is not None:
            if (
                not isinstance(idempotency_key, str)
                or not idempotency_key
                or len(idempotency_key) > MAX_IDEMPOTENCY_KEY_CHARS
            ):
                raise ValueError("idempotency_key is invalid")
        if not isinstance(session_id, str) or not session_id:
            raise ValueError("session_id must not be empty")

    def _prune_expired_locked(self, now: float) -> None:
        pruned = self._store.prune_expired(now)
        if pruned:
            log.info("MCP pruned %d expired delivery records", pruned)

    def _idempotent_record_locked(
        self,
        *,
        idempotency_hash: str,
        text_sha256: str,
        session_id: str,
    ) -> Optional[Dict[str, Any]]:
        existing_id = self._store.by_idempotency.get(idempotency_hash)
        if existing_id is None:
            return None
        existing = self._store.records.get(existing_id)
        if existing is None:
            self._store.by_idempotency.pop(idempotency_hash, None)
            return None
        if (
            existing.get("text_sha256") != text_sha256
            or existing.get("session_id") != session_id
        ):
            raise McpIdempotencyConflict(
                "idempotency_key was already used with different content"
            )
        return existing

    async def _wait_for_result(
        self,
        record_id: str,
        *,
        timeout_s: float,
    ) -> Dict[str, Any]:
        deadline = self._clock() + timeout_s
        while True:
            async with self._condition:
                record = self._store.records.get(record_id)
                if record is None:
                    return {
                        "delivered": False,
                        "status": "ambiguous",
                        "channel": None,
                        "session_id": None,
                        "message_id": None,
                        "delivery_id": record_id,
                    }
                result = self._result(record)
                state = str(record.get("state") or "")
                now = self._clock()
                if state in TERMINAL_STATES:
                    return result
                last_attempt = record.get("last_attempt_at")
                next_attempt = record.get("next_attempt_at")
                if (
                    state == "queued"
                    and isinstance(last_attempt, (int, float))
                    and not isinstance(last_attempt, bool)
                    and isinstance(next_attempt, (int, float))
                    and not isinstance(next_attempt, bool)
                    and float(next_attempt) > now
                ):
                    return result
                remaining = deadline - now
                if remaining <= 0:
                    return result
                try:
                    await asyncio.wait_for(
                        self._condition.wait(),
                        timeout=min(remaining, 0.5),
                    )
                except asyncio.TimeoutError:
                    pass

    def _connected(self) -> bool:
        value = getattr(self._muse, "connected", True)
        return bool(value)

    @staticmethod
    def _copy_record(record: Mapping[str, Any]) -> Dict[str, Any]:
        copied: Dict[str, Any] = {}
        for key, value in record.items():
            copied[key] = dict(value) if isinstance(value, dict) else value
        return copied

    async def _next_claim(self) -> Optional[Dict[str, Any]]:
        async with self._condition:
            while not self._stop_requested:
                now = self._clock()
                if now >= self._next_prune_at:
                    pruned = self._store.prune_expired(now)
                    if pruned:
                        log.info(
                            "MCP pruned %d expired delivery records",
                            pruned,
                        )
                    self._next_prune_at = now + 60.0
                queued = [
                    record
                    for record in self._store.records.values()
                    if record.get("state") == "queued"
                ]
                if not queued:
                    await self._condition.wait()
                    continue
                record = min(
                    queued,
                    key=lambda item: (
                        float(item.get("next_attempt_at") or 0),
                        float(item.get("created_at") or 0),
                        str(item.get("id") or ""),
                    ),
                )
                next_attempt = float(record.get("next_attempt_at") or 0)
                if next_attempt > now:
                    try:
                        await asyncio.wait_for(
                            self._condition.wait(),
                            timeout=next_attempt - now,
                        )
                    except asyncio.TimeoutError:
                        pass
                    continue
                if not self._connected():
                    updated = self._copy_record(record)
                    updated["last_attempt_at"] = now
                    updated["next_attempt_at"] = now + self._offline_retry_s
                    updated["updated_at"] = now
                    updated["last_error"] = "channel_unavailable"
                    try:
                        self._store.put(updated)
                    except OSError as exc:
                        log.warning(
                            "MCP offline retry state could not be persisted "
                            "(error=%s)",
                            type(exc).__name__,
                        )
                    self._store.records[str(updated["id"])] = updated
                    self._condition.notify_all()
                    continue

                claimed = self._copy_record(record)
                claimed["state"] = "sending"
                claimed["attempts"] = int(record.get("attempts") or 0) + 1
                claimed["last_attempt_at"] = now
                claimed["updated_at"] = now
                claimed["last_error"] = None
                try:
                    self._store.put(claimed)
                except OSError as exc:
                    log.warning(
                        "MCP delivery could not enter durable sending state "
                        "(error=%s); will retry without sending",
                        type(exc).__name__,
                    )
                    raise _StorageTransient from exc
                self._store.records[str(claimed["id"])] = claimed
                self._condition.notify_all()
                return claimed
        return None

    async def _worker_loop(self) -> None:
        while not self._stop_requested:
            try:
                claimed = await self._next_claim()
            except asyncio.CancelledError:
                raise
            except _StorageTransient:
                await asyncio.sleep(1.0)
                continue
            except Exception as exc:
                log.warning(
                    "MCP delivery worker failed while claiming work "
                    "(error=%s)",
                    type(exc).__name__,
                )
                await asyncio.sleep(1.0)
                continue
            if claimed is None:
                continue
            try:
                await self._deliver(claimed)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.warning(
                    "MCP delivery worker failed "
                    "(delivery_id=%s, error=%s)",
                    str(claimed.get("id") or ""),
                    type(exc).__name__,
                )
                await self._mark_ambiguous(
                    str(claimed["id"]),
                    "worker_failure",
                )

    def _notify_default_session(self, session_id: str) -> None:
        if (
            self._default_session_id is None
            or session_id != self._default_session_id
            or self._on_default_session_send is None
        ):
            return
        try:
            self._on_default_session_send()
        except Exception as exc:
            log.warning(
                "MCP default-session forwarding callback failed "
                "(error=%s)",
                type(exc).__name__,
            )

    async def _deliver(self, record: Dict[str, Any]) -> None:
        record_id = str(record["id"])
        session_id = str(record["session_id"])
        text = record.get("text")
        if not isinstance(text, str) or not text:
            await self._mark_ambiguous(record_id, "stored_text_missing")
            return
        self._notify_default_session(session_id)
        try:
            sender = getattr(self._muse, "send_message_to_session", None)
            if not callable(sender):
                raise MuseUnavailable(
                    "Muse client does not support target-session sends"
                )
            ack = await sender(session_id, text)
        except asyncio.CancelledError:
            raise
        except MuseSendUncertain as exc:
            await self._mark_ambiguous(record_id, _safe_error_code(exc))
            return
        except MuseValidationError as exc:
            await self._mark_ambiguous(record_id, _safe_error_code(exc))
            return
        except MuseSendRejected as exc:
            await self._retry_or_ambiguous(
                record_id,
                _safe_error_code(exc),
            )
            return
        except MuseUnavailable as exc:
            await self._retry_or_ambiguous(
                record_id,
                _safe_error_code(exc),
            )
            return
        except Exception as exc:
            await self._mark_ambiguous(
                record_id,
                _safe_error_code(exc),
            )
            return
        channel = getattr(ack, "channel", None)
        if not isinstance(channel, str) or not channel:
            active = getattr(self._muse, "active_channel", None)
            if not isinstance(active, str) or not active:
                active = getattr(self._muse, "backend_name", None)
            channel = active if isinstance(active, str) and active else None
        message_id = getattr(ack, "message_id", None)
        if not isinstance(message_id, str) or not message_id:
            message_id = None
        await self._mark_delivered(
            record_id,
            channel=channel,
            message_id=message_id,
        )

    async def _retry_or_ambiguous(
        self,
        record_id: str,
        error_code: str,
    ) -> None:
        async with self._condition:
            record = self._store.records.get(record_id)
            if record is None or record.get("state") != "sending":
                return
            attempts = int(record.get("attempts") or 0)
            if attempts >= self._max_attempts:
                self._finish_locked(
                    record,
                    state="ambiguous",
                    error_code="retry_limit_reached",
                )
                await self._persist_terminal_locked(record)
                return
            now = self._clock()
            delay = min(
                self._retry_base_s * (2 ** max(0, attempts - 1)),
                self._retry_max_s,
            )
            updated = self._copy_record(record)
            updated["state"] = "queued"
            updated["last_error"] = error_code
            updated["next_attempt_at"] = now + delay
            updated["updated_at"] = now
            try:
                self._store.put(updated)
            except OSError as exc:
                log.warning(
                    "MCP retry state could not be persisted "
                    "(delivery_id=%s, error=%s); suppressing duplicate risk",
                    record_id,
                    type(exc).__name__,
                )
                self._finish_locked(
                    record,
                    state="ambiguous",
                    error_code="state_persist_failed",
                )
                await self._persist_terminal_locked(record)
                return
            self._store.records[record_id] = updated
            self._condition.notify_all()
            log.warning(
                "MCP delivery queued for retry "
                "(delivery_id=%s, attempts=%d, error=%s, retry_in_s=%.1f)",
                record_id,
                attempts,
                error_code,
                delay,
            )

    def _finish_locked(
        self,
        record: Dict[str, Any],
        *,
        state: str,
        error_code: Optional[str] = None,
        channel: Optional[str] = None,
        message_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        finished = self._copy_record(record)
        finished["state"] = state
        now = self._clock()
        finished["completed_at"] = now
        finished["updated_at"] = now
        finished["last_error"] = error_code
        finished["channel"] = channel
        finished["message_id"] = message_id
        finished.pop("text", None)
        return finished

    async def _persist_terminal_locked(
        self,
        record: Dict[str, Any],
    ) -> None:
        record_id = str(record["id"])
        try:
            self._store.put(record)
        except OSError as exc:
            log.warning(
                "MCP terminal state could not be persisted "
                "(delivery_id=%s, state=%s, error=%s)",
                record_id,
                record.get("state"),
                type(exc).__name__,
            )
            if record.get("state") == "delivered":
                fallback = self._copy_record(record)
                fallback["state"] = "ambiguous"
                fallback["last_error"] = "ack_state_persist_failed"
                try:
                    self._store.put(fallback)
                except OSError:
                    pass
                record = fallback
        self._store.records[record_id] = record
        self._condition.notify_all()

    async def _mark_delivered(
        self,
        record_id: str,
        *,
        channel: Optional[str],
        message_id: Optional[str],
    ) -> None:
        async with self._condition:
            record = self._store.records.get(record_id)
            if record is None or record.get("state") != "sending":
                return
            finished = self._finish_locked(
                record,
                state="delivered",
                channel=channel,
                message_id=message_id,
            )
            await self._persist_terminal_locked(finished)

    async def _mark_ambiguous(
        self,
        record_id: str,
        error_code: str,
    ) -> None:
        async with self._condition:
            record = self._store.records.get(record_id)
            if record is None or record.get("state") in TERMINAL_STATES:
                return
            finished = self._finish_locked(
                record,
                state="ambiguous",
                error_code=error_code,
            )
            await self._persist_terminal_locked(finished)
