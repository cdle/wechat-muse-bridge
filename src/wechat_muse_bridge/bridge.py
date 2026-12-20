"""Bridge coordination, reply routing, typing, durable execution, and local push."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import ipaddress
import logging
import os
import re
import socket
import time
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Awaitable, Callable, Dict, List, Mapping, Optional, Sequence, Tuple
from urllib.parse import unquote, urlsplit

import httpx
from uniseg.graphemecluster import grapheme_clusters

from .config import Settings
from .emoji import (
    adjust_wechat_stream_cut,
    wechat_codes_to_unicode,
    wechat_stream_safe_prefix_length,
)
from .ilink_client import (
    ContextTokenError,
    IlinkClient,
    MediaError,
    detect_media_kind,
    sanitize_filename,
)
from .logging_setup import debug_payload
from .media import ConvertedMessage, MessageConverter, store_downloaded_file
from .muse_client import (
    MuseClient,
    MuseSendRejected,
    MuseSendUncertain,
    MuseUnavailable,
    MuseValidationError,
)
from .storage import (
    ContextStore,
    DurableInbox,
    JsonRecordStore,
    SeenStore,
    atomic_write_json,
    ensure_private_dir,
    read_json,
)
from .text import (
    ChoiceResolution,
    FileNotAllowed,
    FilePolicy,
    WidgetRegistry,
    extract_file_markers,
    message_identifier_aliases,
    message_summary,
    resolve_choice,
    split_message,
    transcript_text,
)

log = logging.getLogger(__name__)

SILENT_PRESENTATION_KINDS = frozenset(
    {"progress", "browser", "browser_progress", "status", "tool_progress"}
)
TYPING_TERMINAL_TASK_STATUSES = frozenset(
    {
        "interrupted",
        "errored",
        "failed",
        "cancelled",
        "canceled",
        "completed",
        "succeeded",
        "not_found",
        "pending_user_confirmation",
        "needs_approval",
        "waiting_for_approval",
        "awaiting_approval",
    }
)
STREAM_ABORT_TASK_STATUSES = TYPING_TERMINAL_TASK_STATUSES - {
    "completed",
    "succeeded",
}
TYPING_ACTIVE_AGENT_ACTIVITIES = frozenset({"working", "responding", "compacting"})
TYPING_TERMINAL_AGENT_ACTIVITIES = frozenset(
    {"needs_approval", "interrupted", "errored", "failed", "cancelled", "canceled"}
)
USER_MESSAGE_EVENTS = frozenset({"message.user", "user.message", "delta.user_message"})
FINAL_REPLY_EVENTS = frozenset({"delta.message_done", "message.assistant"})
STREAM_BOUNDARY_CHARS = frozenset("。！？!?…")
STREAM_CLOSING_CHARS = frozenset("”’」』）)]】》〉\"'")
STREAM_SOFT_BOUNDARY_CHARS = frozenset("，,；;：:、")
STREAM_BUFFER_LIMIT = 1_000_000
STREAM_MAX_STATES = 256
STREAM_BARRIER_EVENT_PREFIXES = ("tool.", "subagent.")
EVENT_RECEIVED_AT_KEY = "_wmb_received_at"
EVENT_MUSE_STATUS_KEY = "_wmb_muse_status"
EVENT_JUST_RECONNECTED_KEY = "_wmb_just_reconnected"
EVENT_SEQ_GAP_KEY = "_wmb_seq_gap"
EVENT_CONNECTION_AGE_MS_KEY = "_wmb_connection_age_ms"
EVENT_RECEIVED_WALL_MS_KEY = "_wmb_received_wall_ms"
MEDIA_PRESENTATION_KINDS = frozenset({"image", "video", "audio", "file"})


@dataclass(frozen=True)
class OutboundAction:
    text: str = ""
    file_path: Optional[Path] = None
    media_kind: str = "auto"


@dataclass(frozen=True)
class ReplyBatch:
    owner_id: str
    actions: Tuple[OutboundAction, ...]
    finish_typing: bool = False
    activate_choices: Tuple[str, ...] = ()
    replace_choices: bool = False
    source_id: str = ""
    streamed: bool = False
    stream_first: bool = False
    stream_final: bool = False
    stream_started_at: Optional[float] = None
    done_received_at: Optional[float] = None
    muse_status: str = ""
    just_reconnected: bool = False
    seq_gap: Optional[int] = None
    connection_age_ms: Optional[int] = None
    received_wall_ms: Optional[int] = None


@dataclass
class _ReplyStream:
    message_id: str
    first_append_at: float
    segment_started_at: float
    eligible_after: float
    order: int
    pending: str = ""
    emitted_raw: str = ""
    sent_fragments: List[str] = field(default_factory=list)
    first_batch_created: bool = False
    sentence_ready_logged: bool = False
    early_enabled: bool = True
    owner_id: Optional[str] = None
    aborted: bool = False
    aborted_at: Optional[float] = None


def _stream_safe_prefix_length(text: str) -> int:
    marker_at = text.find("[[")
    if marker_at >= 0:
        return marker_at
    return wechat_stream_safe_prefix_length(text)


def _stream_has_sentence_content(text: str, boundary_index: int) -> bool:
    return any(
        not character.isspace()
        and character not in STREAM_BOUNDARY_CHARS
        and character not in STREAM_CLOSING_CHARS
        for character in text[:boundary_index]
    )


def _stream_sentence_cut(text: str, limit: int, min_chars: int) -> Optional[int]:
    window_end = min(len(text), limit)
    best: Optional[int] = None
    index = 0
    while index < window_end:
        character = text[index]
        if character in STREAM_BOUNDARY_CHARS:
            if not _stream_has_sentence_content(text, index):
                index += 1
                continue
            end = index + 1
            while end < len(text) and text[end] in STREAM_BOUNDARY_CHARS:
                end += 1
            while end < len(text) and text[end] in STREAM_CLOSING_CHARS:
                end += 1
            while end < len(text) and text[end] in " \t":
                end += 1
            if end <= limit:
                best = end
            index = end
            continue
        if character == ".":
            previous = text[index - 1] if index > 0 else ""
            following = text[index + 1] if index + 1 < len(text) else ""
            decimal = previous.isdigit() and following.isdigit()
            sentence_end = (
                index + 1 == len(text)
                or following.isspace()
                or following in STREAM_CLOSING_CHARS
            )
            if (
                not decimal
                and sentence_end
                and _stream_has_sentence_content(text, index)
            ):
                end = index + 1
                while end < len(text) and text[end] in STREAM_CLOSING_CHARS:
                    end += 1
                while end < len(text) and text[end] in " \t":
                    end += 1
                if end <= limit:
                    best = end
                index = end
                continue
        if character == "\n":
            end = index
            while end < len(text) and text[end] == "\n":
                end += 1
            prefix_length = len(text[:end].strip())
            if end <= limit and (
                end - index >= 2 or prefix_length >= min_chars
            ):
                best = end
            index = end
            continue
        index += 1
    return best


def _stream_soft_cut(text: str, limit: int) -> int:
    if limit >= len(text):
        return len(text)
    window = text[:limit]
    floor = max(1, limit // 2)
    for index in range(len(window) - 1, floor - 1, -1):
        if window[index] in STREAM_SOFT_BOUNDARY_CHARS or window[index].isspace():
            return index + 1
    end = 0
    for cluster in grapheme_clusters(text):
        next_end = end + len(cluster)
        if next_end > limit:
            break
        end = next_end
    return max(1, end)


def _strip_stream_fragments(
    final_text: str,
    fragments: Sequence[str],
) -> Tuple[str, bool]:
    cursor = 0
    for fragment in fragments:
        visible = fragment.strip()
        if not visible:
            continue
        while cursor < len(final_text) and final_text[cursor].isspace():
            cursor += 1
        fragment_index = 0
        final_index = cursor
        while fragment_index < len(visible):
            if visible[fragment_index].isspace():
                while (
                    fragment_index < len(visible)
                    and visible[fragment_index].isspace()
                ):
                    fragment_index += 1
                while (
                    final_index < len(final_text)
                    and final_text[final_index].isspace()
                ):
                    final_index += 1
                continue
            if (
                final_index >= len(final_text)
                or final_text[final_index] != visible[fragment_index]
            ):
                return "", False
            fragment_index += 1
            final_index += 1
        if final_index == cursor:
            return "", False
        cursor = final_index
    return final_text[cursor:], True


def _safe_log_identifier(value: str) -> str:
    cleaned = "".join(
        character if character.isalnum() or character in "-_.:" else "_"
        for character in value[:80]
    )
    return cleaned or "unknown"


def _event_received_at(event: Mapping[str, Any]) -> Optional[float]:
    value = event.get(EVENT_RECEIVED_AT_KEY)
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return float(value)
    return None


def _event_optional_int(event: Mapping[str, Any], key: str) -> Optional[int]:
    value = event.get(key)
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    return None


def _event_transport_status(event: Mapping[str, Any]) -> str:
    value = event.get(EVENT_MUSE_STATUS_KEY)
    if not isinstance(value, str):
        return "unknown"
    cleaned = "".join(
        character if character.isalnum() or character in "-_" else "_"
        for character in value.strip().lower()[:32]
    )
    return cleaned or "unknown"


@dataclass(frozen=True)
class FetchedMedia:
    path: Path
    filename: str
    mime_type: str
    size: int
    via: str = ""


def _safe_http_url(value: Any) -> Optional[str]:
    if not isinstance(value, str):
        return None
    candidate = value.strip()
    if not candidate or any(character.isspace() for character in candidate):
        return None
    try:
        parts = urlsplit(candidate)
    except ValueError:
        return None
    if parts.scheme not in {"http", "https"} or not parts.hostname:
        return None
    if "@" in parts.netloc:
        return None
    return candidate


URL_KEY_PENALTIES = {
    "avatar": -300,
    "thumbnail": -240,
    "thumb": -240,
    "preview": -220,
    "icon": -220,
    "poster": -160,
    "lowres": -120,
    "small": -80,
    "cover": -80,
}


def _presentation_key_score(key: str) -> int:
    normalized = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", key).lower()
    tokens = set(re.split(r"[^a-z0-9]+", normalized))
    if "original" in tokens:
        score = 120
    elif any(token in tokens for token in ("full", "fullsize", "large", "hd", "highres")):
        score = 100
    elif "url" in tokens:
        score = 80
    elif "download" in tokens:
        score = 70
    elif "src" in tokens or "source" in tokens:
        score = 60
    elif "path" in tokens:
        score = 50
    else:
        score = 0
    if tokens & {"file", "image", "video", "audio", "media", "asset", "attachment", "resource"}:
        score += 10
    for token, penalty in URL_KEY_PENALTIES.items():
        if token in normalized:
            score += penalty
    return score


def presentation_url_candidates(payload: Any) -> Tuple[str, ...]:
    found: Dict[str, Tuple[int, int]] = {}
    seen_containers = set()
    order = 0

    def visit(value: Any, path: Tuple[str, ...], depth: int) -> None:
        nonlocal order
        if depth > 16 or order >= 512:
            return
        if isinstance(value, dict):
            identity = id(value)
            if identity in seen_containers:
                return
            seen_containers.add(identity)
            for key, child in value.items():
                if order >= 512:
                    break
                visit(child, path + (str(key),), depth + 1)
            return
        if isinstance(value, list):
            identity = id(value)
            if identity in seen_containers:
                return
            seen_containers.add(identity)
            for child in value[:128]:
                if order >= 512:
                    break
                visit(child, path, depth + 1)
            return
        if not isinstance(value, str):
            return
        url = _safe_http_url(value)
        if url is None:
            return
        score = sum(_presentation_key_score(part) for part in path)
        current_order = order
        order += 1
        previous = found.get(url)
        if previous is None or score > previous[0]:
            found[url] = (score, previous[1] if previous is not None else current_order)

    visit(payload, (), 0)
    ranked = sorted(found.items(), key=lambda item: (-item[1][0], item[1][1]))
    return tuple(url for url, _ in ranked)


def _url_host(value: Any) -> Optional[str]:
    if not isinstance(value, str):
        return None
    try:
        parts = urlsplit(value.strip())
    except ValueError:
        return None
    if parts.scheme not in {"http", "https"} or not parts.hostname:
        return None
    return parts.hostname.rstrip(".").lower()


def _is_muse_internal_media_host(host: Optional[str]) -> bool:
    normalized = (host or "").rstrip(".").lower()
    return normalized == "metaaivm.com" or normalized.endswith(".metaaivm.com")


def _safe_structure_key(value: Any) -> str:
    text = str(value)
    host = _url_host(text)
    if host:
        return f"url[{host}]"
    cleaned = "".join(
        character if character.isalnum() or character in "_.-" else "_"
        for character in text
    )[:48]
    return cleaned or "_"


def _safe_payload_structure(
    value: Any,
    *,
    depth: int = 0,
    seen: Optional[set] = None,
) -> str:
    active_seen = seen if seen is not None else set()
    if isinstance(value, str):
        host = _url_host(value)
        return f"url[{host}]" if host else "str"
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, (int, float)):
        return "number"
    if value is None:
        return "null"
    if depth >= 6:
        return type(value).__name__
    if isinstance(value, dict):
        identity = id(value)
        if identity in active_seen:
            return "cycle"
        active_seen.add(identity)
        items = list(value.items())
        parts = [
            f"{_safe_structure_key(key)}:{_safe_payload_structure(child, depth=depth + 1, seen=active_seen)}"
            for key, child in items[:32]
        ]
        if len(items) > 32:
            parts.append(f"...:{len(items) - 32}")
        return "{" + ",".join(parts) + "}"
    if isinstance(value, list):
        identity = id(value)
        if identity in active_seen:
            return "cycle"
        active_seen.add(identity)
        samples = [
            _safe_payload_structure(child, depth=depth + 1, seen=active_seen)
            for child in value[:2]
        ]
        suffix = f"({','.join(samples)})" if samples else ""
        return f"list[{len(value)}]{suffix}"
    return type(value).__name__


def _safe_log_kind(value: str) -> str:
    cleaned = re.sub(r"[^a-z0-9_.-]", "_", value.lower())[:32]
    return cleaned or "unknown"


def _presentation_failure_text(label: str, url: Optional[str], kind: str) -> str:
    if url:
        return f"{label}\n{url}" if label and label != url else url
    kind_labels = {
        "image": "图片",
        "video": "视频",
        "audio": "音频",
        "file": "文件",
        "external_link": "链接",
    }
    description = f"{kind_labels.get(kind, '内容')}未发送"
    return f"{label}：{description}" if label else description


async def validate_public_https_url(url: str) -> str:
    parts = urlsplit(url)
    if parts.scheme != "https" or not parts.hostname:
        raise MediaError("download URL must use https")
    if "@" in parts.netloc or parts.port not in (None, 443):
        raise MediaError("download URL has an invalid origin")
    hostname = parts.hostname.rstrip(".").lower()
    if hostname == "localhost" or hostname.endswith(".local") or hostname.endswith(".internal"):
        raise MediaError("download URL host is not public")
    try:
        literal = ipaddress.ip_address(hostname)
    except ValueError:
        literal = None
    if literal is not None:
        if not literal.is_global:
            raise MediaError("download URL host is not public")
        return url
    try:
        addresses = await asyncio.to_thread(
            socket.getaddrinfo,
            hostname,
            parts.port or 443,
            type=socket.SOCK_STREAM,
        )
    except OSError as exc:
        raise MediaError("download URL host could not be resolved") from exc
    if not addresses:
        raise MediaError("download URL host could not be resolved")
    for address in addresses:
        raw_host = address[4][0]
        try:
            resolved = ipaddress.ip_address(raw_host)
        except ValueError as exc:
            raise MediaError("download URL resolved to an invalid address") from exc
        if not resolved.is_global:
            raise MediaError("download URL resolved to a non-public address")
    return url


class MediaFetcher:
    def __init__(
        self,
        *,
        client: Optional[httpx.AsyncClient] = None,
        validator: Callable[[str], Awaitable[str]] = validate_public_https_url,
        timeout_s: float = 60.0,
    ) -> None:
        self._owns_client = client is None
        self._client = client or httpx.AsyncClient(
            timeout=httpx.Timeout(timeout_s, connect=10.0, write=15.0),
            follow_redirects=False,
        )
        self._validator = validator

    async def close(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    async def validate(self, url: str) -> str:
        return await self._validator(url)

    async def download(
        self,
        url: str,
        *,
        destination_dir: Path,
        filename_hint: str,
        max_bytes: int,
    ) -> FetchedMedia:
        validated = await self.validate(url)
        ensure_private_dir(destination_dir)
        url_name = unquote(Path(urlsplit(validated).path).name)
        filename = sanitize_filename(filename_hint or url_name or "download.bin")
        digest = hashlib.sha256(validated.encode("utf-8")).hexdigest()[:10]
        final_path = destination_dir / f"{digest}-{filename}"
        temporary_path = destination_dir / (
            final_path.name + "." + os.urandom(6).hex() + ".part"
        )
        total = 0
        content_type = "application/octet-stream"
        try:
            async with self._client.stream(
                "GET",
                validated,
                headers={"Accept": "*/*"},
                follow_redirects=False,
            ) as response:
                if response.status_code != 200:
                    raise MediaError(f"presentation download returned HTTP {response.status_code}")
                content_type = response.headers.get("content-type", content_type).split(";", 1)[0].strip()
                declared = response.headers.get("content-length")
                if declared and declared.isdigit() and int(declared) > max_bytes:
                    raise MediaError("presentation media exceeds size limit")
                with temporary_path.open("wb") as output:
                    os.chmod(temporary_path, 0o600)
                    async for chunk in response.aiter_bytes(64 * 1024):
                        total += len(chunk)
                        if total > max_bytes:
                            raise MediaError("presentation media exceeds size limit")
                        output.write(chunk)
                    output.flush()
                    os.fsync(output.fileno())
            os.replace(temporary_path, final_path)
            return FetchedMedia(
                path=final_path,
                filename=filename,
                mime_type=content_type,
                size=total,
            )
        except BaseException:
            with contextlib.suppress(OSError):
                temporary_path.unlink()
            raise


@dataclass
class _TypingState:
    pending: Dict[str, Optional[Tuple[float, str]]]
    observed: Dict[str, None]
    wake: asyncio.Event
    last_activity: float
    typing_on: bool = False
    task: Optional[asyncio.Task] = None
    initial_timing: Optional[Tuple[float, str]] = None


class TypingManager:
    def __init__(
        self,
        *,
        ilink: IlinkClient,
        interval_s: float,
        idle_timeout_s: float,
        clock: Callable[[], float] = time.monotonic,
        session_id: Optional[str] = None,
        seen_store: Optional[JsonRecordStore] = None,
    ) -> None:
        self.ilink = ilink
        self.interval_s = interval_s
        self.idle_timeout_s = idle_timeout_s
        self._clock = clock
        self.session_id = session_id
        self._seen_store = seen_store
        self._seen_memory: Dict[str, Any] = {}
        self._states: Dict[str, _TypingState] = {}
        self._stopped = False

    def _get_state(self, owner_id: str) -> _TypingState:
        state = self._states.get(owner_id)
        if state is None:
            state = _TypingState(
                pending={},
                observed={},
                wake=asyncio.Event(),
                last_activity=self._clock(),
            )
            self._states[owner_id] = state
        return state

    @staticmethod
    def _has_work(state: _TypingState) -> bool:
        return bool(state.pending or state.observed)

    def _touch(self, owner_id: str, state: _TypingState) -> None:
        state.last_activity = self._clock()
        state.wake.set()
        self._ensure_task(owner_id, state)

    def _seen(self, key: str) -> Any:
        if self._seen_store is not None:
            return self._seen_store.get(key)
        return self._seen_memory.get(key)

    def _remember(self, key: str, value: Mapping[str, Any]) -> None:
        if self._seen_store is not None:
            self._seen_store.put(key, dict(value))
            return
        self._seen_memory.pop(key, None)
        self._seen_memory[key] = dict(value)
        while len(self._seen_memory) > 5000:
            self._seen_memory.pop(next(iter(self._seen_memory)), None)

    @staticmethod
    def _key(namespace: str, owner_id: str, identifier: str) -> str:
        return f"{namespace}:{owner_id}:{identifier}"

    def _session_matches(self, event: Mapping[str, Any]) -> bool:
        for name in ("payload", "raw"):
            value = event.get(name)
            mapping = value if isinstance(value, dict) else {}
            session = mapping.get("session_id")
            if isinstance(session, str) and session:
                return not self.session_id or session == self.session_id
        return True

    @staticmethod
    def _event_identifiers(
        event: Mapping[str, Any],
        keys: Sequence[str],
    ) -> Tuple[str, ...]:
        values: List[str] = []
        for name in ("payload", "raw"):
            value = event.get(name)
            mapping = value if isinstance(value, dict) else {}
            for key in keys:
                candidate = mapping.get(key)
                if isinstance(candidate, str):
                    cleaned = candidate.strip()
                    if cleaned and cleaned not in values:
                        values.append(cleaned)
        return tuple(values)

    def note_outbound(self, owner_id: str, message_id: str) -> None:
        cleaned = message_id.strip() if isinstance(message_id, str) else ""
        if not cleaned:
            return
        self._remember(
            self._key("outbound", owner_id, cleaned),
            {"kind": "outbound"},
        )

    def _completed_work(self, owner_id: str, work_key: str) -> bool:
        return self._seen(self._key("completed", owner_id, work_key)) is not None

    def _mark_completed(self, owner_id: str, work_key: str) -> None:
        if not work_key.endswith(":unidentified"):
            self._remember(
                self._key("completed", owner_id, work_key),
                {"kind": "completed"},
            )

    def _ensure_task(self, owner_id: str, state: _TypingState) -> None:
        if state.task is None or state.task.done():
            state.task = asyncio.create_task(
                self._run(owner_id, state),
                name=f"typing-{hashlib.sha256(owner_id.encode()).hexdigest()[:8]}",
            )

    def begin(
        self,
        owner_id: str,
        request_id: str,
        *,
        poll_return_at: Optional[float] = None,
    ) -> None:
        state = self._get_state(owner_id)
        if request_id in state.pending:
            return
        had_work = self._has_work(state)
        timing_base = (
            self._clock() if poll_return_at is None else float(poll_return_at)
        )
        timing_id = hashlib.sha256(request_id.encode("utf-8")).hexdigest()[:12]
        state.pending[request_id] = (timing_base, timing_id)
        if poll_return_at is not None:
            log.info(
                "typing timing id=%s event=poll_return elapsed_ms=0",
                timing_id,
            )
        if not had_work:
            state.initial_timing = (timing_base, timing_id)
        self._touch(owner_id, state)

    def note_forward_complete(
        self,
        owner_id: str,
        request_id: str,
        *,
        outcome: str = "ok",
    ) -> None:
        state = self._states.get(owner_id)
        if state is None:
            return
        timing = state.pending.get(request_id)
        if not isinstance(timing, tuple):
            return
        state.pending[request_id] = None
        timing_base, timing_id = timing
        elapsed_ms = max(
            0,
            int((self._clock() - timing_base) * 1000),
        )
        safe_outcome = re.sub(
            r"[^a-z0-9_-]",
            "_",
            outcome.lower(),
        )[:48] or "unknown"
        log.info(
            "typing timing id=%s event=forward_done elapsed_ms=%d outcome=%s",
            timing_id,
            elapsed_ms,
            safe_outcome,
        )

    def finish(
        self,
        owner_id: str,
        request_id: Optional[str] = None,
        *,
        count: int = 1,
    ) -> None:
        state = self._states.get(owner_id)
        if state is None:
            return
        if request_id is not None:
            state.pending.pop(request_id, None)
        else:
            for _ in range(max(0, count)):
                if state.pending:
                    state.pending.pop(next(iter(state.pending)), None)
                elif state.observed:
                    work_key = next(iter(state.observed))
                    state.observed.pop(work_key, None)
                    self._mark_completed(owner_id, work_key)
                else:
                    break
        state.wake.set()

    def observe(self, owner_id: str, event: Mapping[str, Any]) -> bool:
        if not self._session_matches(event):
            return False
        state = self._states.get(owner_id)
        payload = event.get("payload")
        payload_map = payload if isinstance(payload, dict) else {}
        name = str(event.get("event") or "")
        if not name or payload_map.get("is_thread") is True:
            return False
        role = payload_map.get("role")
        is_user = (
            isinstance(role, str) and role.lower() == "user"
        ) or name in USER_MESSAGE_EVENTS
        final_reply = (
            not is_user
            and name in FINAL_REPLY_EVENTS
            and payload_map.get("display_text_ready") is not False
        )

        if is_user:
            identifiers = self._event_identifiers(
                event,
                ("message_id", "client_message_id", "request_id", "id"),
            )
            if not identifiers:
                return False
            if any(
                self._seen(self._key("outbound", owner_id, identifier))
                is not None
                for identifier in identifiers
            ):
                return False
            if any(
                self._seen(self._key("user", owner_id, identifier))
                is not None
                for identifier in identifiers
            ):
                return False
            for identifier in identifiers:
                self._remember(
                    self._key("user", owner_id, identifier),
                    {"kind": "user"},
                )
            if state is not None and self._has_work(state):
                self._touch(owner_id, state)
                return False
            state = self._get_state(owner_id)
            state.observed[f"user:{identifiers[0]}"] = None
            self._touch(owner_id, state)
            return False

        activity_code = payload_map.get("activity_code")
        task_status = payload_map.get("status")
        activity_text = (
            activity_code.strip().lower()
            if isinstance(activity_code, str)
            else ""
        )
        task_text = (
            task_status.strip().lower()
            if isinstance(task_status, str)
            else ""
        )
        terminal = (
            name == "task.status" and task_text in TYPING_TERMINAL_TASK_STATUSES
        ) or (
            name == "agent.status"
            and activity_text in TYPING_TERMINAL_AGENT_ACTIVITIES
        )
        if terminal:
            if state is not None:
                for work_key in state.observed:
                    self._mark_completed(owner_id, work_key)
                state.pending.clear()
                state.observed.clear()
                state.wake.set()
            return False

        starts_work = (
            name == "agent.status"
            and activity_text in TYPING_ACTIVE_AGENT_ACTIVITIES
        ) or (name == "task.status" and task_text == "waiting_for_subagents")
        if starts_work:
            if state is not None and self._has_work(state):
                self._touch(owner_id, state)
                return final_reply
            identifiers = self._event_identifiers(
                event,
                ("task_id", "run_id", "agent_id", "message_id", "id"),
            )
            identifier = identifiers[0] if identifiers else ""
            work_key = (
                f"{name}:{identifier}" if identifier else f"{name}:unidentified"
            )
            if identifier and self._completed_work(owner_id, work_key):
                return final_reply
            state = self._get_state(owner_id)
            state.observed[work_key] = None
            self._touch(owner_id, state)
            return final_reply

        if state is not None and self._has_work(state):
            self._touch(owner_id, state)
        return final_reply

    async def _run(self, owner_id: str, state: _TypingState) -> None:
        try:
            last_sent_at: Optional[float] = None
            while self._has_work(state) and not self._stopped:
                now = self._clock()
                if now - state.last_activity >= self.idle_timeout_s:
                    state.pending.clear()
                    state.observed.clear()
                    break
                if last_sent_at is not None:
                    until_renew = self.interval_s - (now - last_sent_at)
                    if until_renew > 0:
                        until_idle = self.idle_timeout_s - (
                            now - state.last_activity
                        )
                        state.wake.clear()
                        if not self._has_work(state) or self._stopped:
                            continue
                        try:
                            await asyncio.wait_for(
                                state.wake.wait(),
                                timeout=min(until_renew, max(0.0, until_idle)),
                            )
                        except asyncio.TimeoutError:
                            pass
                        continue
                timing = state.initial_timing
                state.initial_timing = None
                if timing is None:
                    succeeded = await self.ilink.update_typing(
                        owner_id,
                        status=1,
                    )
                else:
                    succeeded = await self.ilink.update_typing(
                        owner_id,
                        status=1,
                        timing_base=timing[0],
                        timing_id=timing[1],
                    )
                state.typing_on = state.typing_on or succeeded
                last_sent_at = self._clock()
        finally:
            if state.typing_on and not self._stopped:
                await self.ilink.update_typing(owner_id, status=2)
                state.typing_on = False
            state.task = None
            if self._has_work(state) and not self._stopped:
                self._ensure_task(owner_id, state)

    async def stop(self) -> None:
        self._stopped = True
        tasks: List[asyncio.Task] = []
        for state in self._states.values():
            state.pending.clear()
            state.observed.clear()
            state.wake.set()
            if state.task is not None:
                tasks.append(state.task)
        for task in tasks:
            try:
                await asyncio.wait_for(asyncio.shield(task), 2.0)
            except asyncio.TimeoutError:
                task.cancel()
            except BaseException:
                pass
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    def pending_count(self) -> int:
        return sum(
            len(state.pending) + len(state.observed)
            for state in self._states.values()
        )


class MuseReplyRouter:
    def __init__(
        self,
        *,
        session_id: str,
        owner_provider: Callable[[], Optional[str]],
        widgets: WidgetRegistry,
        outbound_seen: JsonRecordStore,
        selection_store: JsonRecordStore,
        file_policy: FilePolicy,
        media_fetcher: MediaFetcher,
        outbound_dir: Path,
        max_outbound_file_bytes: int,
        tunnel_media_source: Optional[Any] = None,
        tunnel_files_dir: Optional[Path] = None,
        clock: Callable[[], float] = time.time,
        stream_flush_delay_s: float = 0.5,
        stream_first_flush_chars: int = 80,
        stream_flush_chars: int = 240,
        stream_min_flush_chars: int = 12,
        stream_early_send_enabled: bool = False,
        stream_clock: Optional[Callable[[], float]] = None,
    ) -> None:
        if (
            stream_flush_delay_s <= 0
            or stream_min_flush_chars < 1
            or stream_first_flush_chars < stream_min_flush_chars
            or stream_flush_chars < stream_first_flush_chars
        ):
            raise ValueError("stream flush settings are invalid")
        self.session_id = session_id
        self.owner_provider = owner_provider
        self.widgets = widgets
        self.outbound_seen = outbound_seen
        self.selection_store = selection_store
        self.file_policy = file_policy
        self.media_fetcher = media_fetcher
        self.outbound_dir = outbound_dir
        self.max_outbound_file_bytes = max_outbound_file_bytes
        self.tunnel_media_source = tunnel_media_source
        self.tunnel_files_dir = tunnel_files_dir or self.file_policy.roots[0]
        self._clock = clock
        self.stream_flush_delay_s = stream_flush_delay_s
        self.stream_first_flush_chars = stream_first_flush_chars
        self.stream_flush_chars = stream_flush_chars
        self.stream_min_flush_chars = stream_min_flush_chars
        self.stream_early_send_enabled = bool(stream_early_send_enabled)
        self._stream_clock = stream_clock or time.monotonic
        self._streams: Dict[str, _ReplyStream] = {}
        self._stream_order = 0
        self._aborted_streams: Dict[str, None] = {}

    def active_choices(self, owner_id: str) -> Tuple[str, ...]:
        record = self.selection_store.get("active")
        if (
            isinstance(record, dict)
            and record.get("owner_id") == owner_id
            and isinstance(record.get("choices"), list)
            and all(isinstance(choice, str) for choice in record["choices"])
        ):
            return tuple(record["choices"])
        return ()

    def resolve_user_choice(self, owner_id: str, text: str) -> ChoiceResolution:
        choices = self.active_choices(owner_id)
        return resolve_choice(text, choices)

    def clear_choices(self) -> None:
        self.selection_store.clear()

    def activate_choices(self, owner_id: str, choices: Sequence[str], source_id: str) -> None:
        if not choices:
            self.selection_store.clear()
            return
        self.selection_store.put(
            "active",
            {
                "owner_id": owner_id,
                "choices": list(choices),
                "source_id": source_id,
                "created_at": self._clock(),
            },
        )

    def _claim(self, key: str) -> bool:
        if self.outbound_seen.get(key) is not None:
            return False
        self.outbound_seen.put(
            key,
            {"handled_at": self._clock(), "state": "claimed"},
        )
        return True

    def recover_interrupted_outbound(self) -> None:
        for key, raw in self.outbound_seen.items():
            if not key.startswith("assistant:") or not isinstance(raw, dict):
                continue
            if raw.get("state") not in {"claimed", "sending"}:
                continue
            record = dict(raw)
            record["state"] = "ambiguous"
            record["reason"] = "process_interrupted"
            record["ambiguous_at"] = int(self._clock())
            self.outbound_seen.put(key, record)
            log.warning(
                "WeChat outbound delivery ambiguous "
                "(reply_id=%s, channel=wechat, result=ambiguous, "
                "reason=process_interrupted)",
                _safe_log_identifier(key.split(":", 1)[1]),
            )

    @staticmethod
    def _event_parts(
        event: Mapping[str, Any],
    ) -> Tuple[str, Mapping[str, Any], Mapping[str, Any]]:
        name = event.get("event")
        payload = event.get("payload")
        raw = event.get("raw")
        return (
            name if isinstance(name, str) else "",
            payload if isinstance(payload, dict) else {},
            raw if isinstance(raw, dict) else {},
        )

    def _session_matches(
        self,
        payload: Mapping[str, Any],
        raw: Mapping[str, Any],
    ) -> bool:
        session = payload.get("session_id") or raw.get("session_id")
        return not (
            isinstance(session, str)
            and session
            and session != self.session_id
        )

    def _log_stream_timing(
        self,
        reply_id: str,
        event_name: str,
        started_at: Optional[float],
        *,
        observed_at: Optional[float] = None,
    ) -> None:
        if not reply_id or started_at is None:
            return
        current = observed_at if observed_at is not None else self._stream_clock()
        elapsed_ms = max(0, int((current - started_at) * 1000))
        log.info(
            "reply stream timing (reply_id=%s, event=%s, elapsed_ms=%d)",
            _safe_log_identifier(reply_id),
            event_name,
            elapsed_ms,
        )

    def log_stream_delivery_timing(
        self,
        reply_id: str,
        event_name: str,
        started_at: Optional[float],
    ) -> None:
        self._log_stream_timing(reply_id, event_name, started_at)

    def log_done_delivery_timing(
        self,
        batch: ReplyBatch,
        event_name: str,
        *,
        observed_at: Optional[float] = None,
    ) -> None:
        if batch.done_received_at is None:
            return
        current = observed_at if observed_at is not None else self._stream_clock()
        elapsed_ms = max(0, int((current - batch.done_received_at) * 1000))
        self._log_done_timing(
            batch.source_id,
            event_name,
            elapsed_ms,
            batch.muse_status or "unknown",
            batch.just_reconnected,
            batch.connection_age_ms,
            batch.seq_gap,
            batch.received_wall_ms,
        )

    def log_done_arrival(
        self,
        reply_id: str,
        event: Mapping[str, Any],
    ) -> None:
        self._log_done_timing(
            reply_id,
            "message_done_received",
            0,
            _event_transport_status(event),
            event.get(EVENT_JUST_RECONNECTED_KEY) is True,
            _event_optional_int(event, EVENT_CONNECTION_AGE_MS_KEY),
            _event_optional_int(event, EVENT_SEQ_GAP_KEY),
            _event_optional_int(event, EVENT_RECEIVED_WALL_MS_KEY),
        )

    @staticmethod
    def _log_done_timing(
        reply_id: str,
        event_name: str,
        elapsed_ms: int,
        muse_status: str,
        just_reconnected: bool,
        connection_age_ms: Optional[int],
        seq_gap: Optional[int],
        received_wall_ms: Optional[int],
    ) -> None:
        seq_gap_text = str(seq_gap) if seq_gap is not None else "none"
        age_text = (
            str(connection_age_ms)
            if connection_age_ms is not None
            else "none"
        )
        wall_text = (
            str(received_wall_ms)
            if received_wall_ms is not None
            else "none"
        )
        log.info(
            "reply done timing (reply_id=%s, event=%s, elapsed_ms=%d, "
            "muse_status=%s, just_reconnected=%d, connection_age_ms=%s, "
            "seq_gap=%s, received_wall_ms=%s)",
            _safe_log_identifier(reply_id),
            event_name,
            elapsed_ms,
            muse_status,
            1 if just_reconnected else 0,
            age_text,
            seq_gap_text,
            wall_text,
        )

    def _remember_aborted(self, message_id: str) -> None:
        self._aborted_streams.pop(message_id, None)
        self._aborted_streams[message_id] = None
        while len(self._aborted_streams) > 500:
            self._aborted_streams.pop(next(iter(self._aborted_streams)), None)

    def _prune_streams(self) -> None:
        if len(self._streams) <= STREAM_MAX_STATES:
            return
        oldest = sorted(
            self._streams.values(),
            key=lambda stream: (stream.order, stream.first_append_at),
        )
        for stream in oldest[: len(self._streams) - STREAM_MAX_STATES]:
            self._streams.pop(stream.message_id, None)
            self._remember_aborted(stream.message_id)

    @staticmethod
    def _ordered_streams(streams: Sequence[_ReplyStream]) -> List[_ReplyStream]:
        return sorted(streams, key=lambda stream: (stream.order, stream.first_append_at))

    def _is_stream_barrier(
        self,
        event_name: str,
        payload: Mapping[str, Any],
    ) -> bool:
        if event_name == "delta.presentation":
            kind = payload.get("kind") or payload.get("type")
            normalized = kind.strip().lower() if isinstance(kind, str) else ""
            return normalized not in SILENT_PRESENTATION_KINDS
        if event_name in {"agent.status", "task.status"}:
            return True
        if event_name.startswith(STREAM_BARRIER_EVENT_PREFIXES):
            return True
        if event_name.startswith("delta.tool"):
            return True
        widgets = payload.get("widgets")
        return (
            event_name != "delta.text_append"
            and isinstance(widgets, list)
            and bool(widgets)
        )

    @staticmethod
    def _terminal_stream_event(
        event_name: str,
        payload: Mapping[str, Any],
    ) -> bool:
        activity = payload.get("activity_code")
        status = payload.get("status")
        activity_text = activity.strip().lower() if isinstance(activity, str) else ""
        status_text = status.strip().lower() if isinstance(status, str) else ""
        return (
            event_name == "task.status"
            and status_text in STREAM_ABORT_TASK_STATUSES
        ) or (
            event_name == "agent.status"
            and activity_text in TYPING_TERMINAL_AGENT_ACTIVITIES
        )

    def abort_streams_before_event(self, event: Mapping[str, Any]) -> None:
        event_name, payload, raw = self._event_parts(event)
        if not self._session_matches(payload, raw):
            return
        if not self._terminal_stream_event(event_name, payload):
            return
        now = self._stream_clock()
        for stream in self._streams.values():
            self._remember_aborted(stream.message_id)
            stream.aborted = True
            stream.aborted_at = now
            stream.pending = ""
        message_id = payload.get("message_id") or raw.get("message_id")
        if isinstance(message_id, str) and message_id:
            self._remember_aborted(message_id)

    def abort_stream_batch(self, message_id: str) -> None:
        if not message_id:
            return
        self._remember_aborted(message_id)
        stream = self._streams.get(message_id)
        if stream is not None:
            stream.aborted = True
            stream.aborted_at = self._stream_clock()
            stream.pending = ""

    def stream_partial_allowed(self, message_id: str) -> bool:
        return not message_id or message_id not in self._aborted_streams

    def stream_now(self) -> float:
        return self._stream_clock()

    def next_stream_deadline(self) -> Optional[float]:
        now = self._stream_clock()
        deadlines: List[float] = []
        for stream in self._streams.values():
            if (
                not stream.early_enabled
                or not stream.owner_id
                or stream.aborted
            ):
                continue
            safe_length = _stream_safe_prefix_length(stream.pending)
            safe_text = stream.pending[:safe_length].strip()
            if len(safe_text) < self.stream_min_flush_chars:
                continue
            deadlines.append(stream.eligible_after)
        if not deadlines:
            return None
        return max(now, min(deadlines))

    def flush_due_streams(self) -> List[ReplyBatch]:
        now = self._stream_clock()
        batches: List[ReplyBatch] = []
        for stream in self._ordered_streams(list(self._streams.values())):
            if (
                not stream.early_enabled
                or not stream.owner_id
                or stream.aborted
                or now < stream.eligible_after
            ):
                continue
            batch = self._flush_stream(
                stream,
                owner_id=stream.owner_id,
                force=False,
                now=now,
            )
            if batch is not None:
                batches.append(batch)
        return batches

    def flush_streams_before_event(self, event: Mapping[str, Any]) -> List[ReplyBatch]:
        event_name, payload, raw = self._event_parts(event)
        if not self._session_matches(payload, raw):
            return []
        if event_name in FINAL_REPLY_EVENTS:
            return []
        if not self._is_stream_barrier(event_name, payload):
            return []
        now = _event_received_at(event)
        if now is None:
            now = self._stream_clock()
        batches: List[ReplyBatch] = []
        for stream in self._ordered_streams(list(self._streams.values())):
            if (
                not stream.early_enabled
                or not stream.owner_id
                or stream.aborted
            ):
                continue
            batch = self._flush_stream(
                stream,
                owner_id=stream.owner_id,
                force=True,
                now=now,
            )
            if batch is not None:
                batches.append(batch)
        return batches

    def _flush_stream(
        self,
        stream: _ReplyStream,
        *,
        owner_id: str,
        force: bool,
        now: float,
    ) -> Optional[ReplyBatch]:
        if not stream.early_enabled or stream.aborted:
            return None
        pending = stream.pending
        safe_length = _stream_safe_prefix_length(pending)
        if safe_length <= 0:
            return None
        safe_text = pending[:safe_length]
        visible = safe_text.strip()
        if not visible:
            if force:
                stream.emitted_raw += safe_text
                stream.pending = pending[safe_length:]
                stream.segment_started_at = now
                stream.eligible_after = now + self.stream_flush_delay_s
            return None

        limit = (
            self.stream_flush_chars
            if stream.first_batch_created
            else self.stream_first_flush_chars
        )
        sentence_cut = _stream_sentence_cut(
            safe_text,
            limit,
            self.stream_min_flush_chars,
        )
        if sentence_cut is not None and not stream.sentence_ready_logged:
            self._log_stream_timing(
                stream.message_id,
                "sentence_ready",
                stream.first_append_at,
                observed_at=now,
            )
            stream.sentence_ready_logged = True
        cut: Optional[int] = None
        if force:
            cut = safe_length
        else:
            cut = sentence_cut
            if cut is None and len(safe_text) >= limit:
                cut = _stream_soft_cut(safe_text, limit)
            elif (
                cut is None
                and now >= stream.eligible_after
                and len(visible) >= self.stream_min_flush_chars
            ):
                cut = _stream_soft_cut(safe_text, len(safe_text))
        if cut is None or cut <= 0:
            return None
        cut = adjust_wechat_stream_cut(safe_text, cut)
        if cut <= 0:
            return None

        raw_chunk = pending[:cut]
        display = raw_chunk.strip()
        stream.pending = pending[cut:]
        stream.emitted_raw += raw_chunk
        stream.segment_started_at = now
        stream.eligible_after = now + self.stream_flush_delay_s
        if not display:
            return None

        first = not stream.first_batch_created
        stream.first_batch_created = True
        stream.sent_fragments.append(display)
        actions = tuple(
            OutboundAction(text=segment)
            for segment in split_message(
                wechat_codes_to_unicode(display)
            )
        )
        return ReplyBatch(
            owner_id=owner_id,
            actions=actions,
            source_id=stream.message_id,
            streamed=True,
            stream_first=first,
            stream_started_at=stream.first_append_at,
        )

    async def handle_event(self, event: Mapping[str, Any]) -> Optional[ReplyBatch]:
        event_name, payload_map, raw_map = self._event_parts(event)
        if not event_name:
            return None
        if not self._session_matches(payload_map, raw_map):
            return None
        observed_at = _event_received_at(event)
        if event_name in FINAL_REPLY_EVENTS:
            final_id = self._final_reply_id_if_candidate(
                event_name,
                payload_map,
                raw_map,
            )
            if final_id is not None:
                self.log_done_arrival(final_id, event)
        self.widgets.observe(event)
        if event_name == "delta.presentation":
            return await self._presentation(payload_map, raw_map)
        batch = self._assistant_message(
            event_name,
            payload_map,
            raw_map,
            observed_at=observed_at,
        )
        if batch is not None and event_name in FINAL_REPLY_EVENTS:
            done_at = observed_at
            if done_at is None:
                done_at = self._stream_clock()
            batch = replace(
                batch,
                done_received_at=done_at,
                muse_status=_event_transport_status(event),
                just_reconnected=bool(
                    event.get(EVENT_JUST_RECONNECTED_KEY) is True
                ),
                seq_gap=_event_optional_int(event, EVENT_SEQ_GAP_KEY),
                connection_age_ms=_event_optional_int(
                    event,
                    EVENT_CONNECTION_AGE_MS_KEY,
                ),
                received_wall_ms=_event_optional_int(
                    event,
                    EVENT_RECEIVED_WALL_MS_KEY,
                ),
            )
        return batch

    def _final_reply_id_if_candidate(
        self,
        event_name: str,
        payload: Mapping[str, Any],
        raw: Mapping[str, Any],
    ) -> Optional[str]:
        if payload.get("role") == "user":
            return None
        if payload.get("display_text_ready") is False:
            return None
        event_label = payload.get("event_name")
        if isinstance(event_label, str) and event_label != "message.assistant":
            return None
        message_id_value = (
            payload.get("message_id")
            or raw.get("message_id")
            or payload.get("id")
        )
        if not isinstance(message_id_value, str) or not message_id_value:
            return None
        if self.outbound_seen.get("assistant:" + message_id_value) is not None:
            return None
        return message_id_value

    def _assistant_message(
        self,
        event_name: str,
        payload: Mapping[str, Any],
        raw: Mapping[str, Any],
        *,
        observed_at: Optional[float] = None,
    ) -> Optional[ReplyBatch]:
        if payload.get("role") == "user":
            return None
        message_id_value = (
            payload.get("message_id")
            or raw.get("message_id")
            or payload.get("id")
        )
        if not isinstance(message_id_value, str) or not message_id_value:
            return None
        message_id = message_id_value
        if self.outbound_seen.get("assistant:" + message_id) is not None:
            self._streams.pop(message_id, None)
            return None
        if event_name == "delta.text_append":
            text_delta = payload.get("text")
            if not isinstance(text_delta, str) or not text_delta:
                return None
            now = observed_at if observed_at is not None else self._stream_clock()
            stream = self._streams.get(message_id)
            if stream is None:
                owner_id = self.owner_provider()
                self._stream_order += 1
                stream = _ReplyStream(
                    message_id=message_id,
                    first_append_at=now,
                    segment_started_at=now,
                    eligible_after=now + self.stream_flush_delay_s,
                    order=self._stream_order,
                    early_enabled=(
                        owner_id is not None
                        and self.stream_early_send_enabled
                    ),
                    owner_id=owner_id,
                )
                self._streams[message_id] = stream
                self._prune_streams()
                if stream.early_enabled:
                    self._log_stream_timing(
                        message_id,
                        "first_delta",
                        now,
                        observed_at=now,
                    )
            if stream.aborted:
                return None
            stream.pending = (stream.pending + text_delta)[-STREAM_BUFFER_LIMIT:]
            if not stream.early_enabled:
                return None
            owner_id = stream.owner_id
            if not owner_id:
                return None
            return self._flush_stream(
                stream,
                owner_id=owner_id,
                force=False,
                now=now,
            )
        if event_name not in {"delta.message_done", "message.assistant"}:
            return None
        if payload.get("display_text_ready") is False:
            return None
        event_label = payload.get("event_name")
        if isinstance(event_label, str) and event_label != "message.assistant":
            return None
        stream = self._streams.get(message_id)
        final_text: Optional[str] = None
        if isinstance(payload.get("display_text"), str):
            final_text = payload["display_text"]
        if not final_text:
            structured = transcript_text(payload.get("transcript"), message_id)
            if structured:
                final_text = structured
        if not final_text and isinstance(payload.get("content"), str):
            final_text = payload["content"]
        if not final_text and stream is not None:
            final_text = stream.emitted_raw + stream.pending
        if not final_text or not final_text.strip():
            self._streams.pop(message_id, None)
            return None
        owner_id = (
            stream.owner_id
            if stream is not None and stream.owner_id
            else self.owner_provider()
        )
        if not owner_id:
            self._streams.pop(message_id, None)
            log.warning("assistant reply dropped because no active owner is available")
            return None
        if stream is not None and stream.early_enabled:
            self._log_stream_timing(
                message_id,
                "message_done",
                stream.first_append_at,
                observed_at=(
                    observed_at
                    if observed_at is not None
                    else self._stream_clock()
                ),
            )
        if not self._claim("assistant:" + message_id):
            self._streams.pop(message_id, None)
            return None
        debug_payload("muse_reply", message_id, {"text": final_text})
        self.clear_choices()

        streamed = stream is not None and stream.early_enabled
        stream_first = False
        stream_started_at: Optional[float] = None
        remaining_text = final_text
        if streamed and stream is not None:
            remaining_text, aligned = _strip_stream_fragments(
                final_text,
                stream.sent_fragments,
            )
            if not aligned:
                log.warning(
                    "assistant final text did not align with streamed segments (reply_id=%s)",
                    _safe_log_identifier(message_id),
                )
            stream_first = not stream.first_batch_created
            stream_started_at = stream.first_append_at
        if stream is not None:
            self._streams.pop(message_id, None)

        marker_extraction = extract_file_markers(remaining_text)
        rendered = self.widgets.render(marker_extraction.remaining_text)
        actions: List[OutboundAction] = []
        rendered_text = wechat_codes_to_unicode(rendered.text)
        for segment in split_message(rendered_text):
            actions.append(OutboundAction(text=segment))
        for raw_path in marker_extraction.paths:
            try:
                resolved = self.file_policy.resolve(raw_path)
                if resolved.stat().st_size > self.max_outbound_file_bytes:
                    actions.append(OutboundAction(text="[文件过大，未发送]"))
                    continue
                actions.append(
                    OutboundAction(
                        file_path=resolved,
                        media_kind=detect_media_kind(resolved, "auto"),
                    )
                )
            except (FileNotAllowed, OSError):
                actions.append(
                    OutboundAction(text="[文件未发送：路径不允许或文件不存在]")
                )
        if not actions and not streamed:
            return None
        return ReplyBatch(
            owner_id=owner_id,
            actions=tuple(actions),
            finish_typing=True,
            activate_choices=rendered.options,
            replace_choices=True,
            source_id=message_id,
            streamed=streamed,
            stream_first=stream_first,
            stream_final=streamed,
            stream_started_at=stream_started_at,
        )

    @staticmethod
    def _presentation_filename_hint(
        kind: str,
        label: str,
        payload: Mapping[str, Any],
        data: Mapping[str, Any],
        file_object: Mapping[str, Any],
        url: str,
    ) -> str:
        for candidate in (
            file_object.get("filename"),
            file_object.get("name"),
            data.get("filename"),
            data.get("file_name"),
            payload.get("filename"),
            payload.get("file_name"),
        ):
            if isinstance(candidate, str) and candidate.strip():
                return candidate.strip()
        url_name = unquote(Path(urlsplit(url).path).name)
        if label:
            url_suffix = Path(url_name).suffix
            if not Path(label).suffix and 0 < len(url_suffix) <= 10:
                return label + url_suffix
            return label
        if url_name:
            return url_name
        return {
            "image": "image.jpg",
            "video": "video.mp4",
            "audio": "audio.bin",
            "file": "file.bin",
        }.get(kind, "file.bin")

    @staticmethod
    def _presentation_media_kind(kind: str, fetched: FetchedMedia) -> str:
        if kind == "image":
            return "image"
        if kind == "video":
            return "video"
        if kind == "audio":
            return "file"
        mime_type = fetched.mime_type.lower()
        if mime_type.startswith("image/"):
            return "image"
        if mime_type.startswith("video/"):
            return "video"
        return detect_media_kind(fetched.path, "auto")

    def _tunnel_owns_url(self, url: str) -> bool:
        source = self.tunnel_media_source
        if source is None:
            return False
        owns = getattr(source, "owns_tunnel_media_url", None)
        if not callable(owns):
            return False
        try:
            return bool(owns(url))
        except Exception:
            return False

    async def _download_tunnel_media(
        self,
        *,
        candidate: str,
        kind: str,
        label: str,
        payload: Mapping[str, Any],
        data: Mapping[str, Any],
        file_object: Mapping[str, Any],
    ) -> FetchedMedia:
        source = self.tunnel_media_source
        if source is None:
            raise RuntimeError("Muse tunnel media source is unavailable")
        filename_hint = self._presentation_filename_hint(
            kind,
            label,
            payload,
            data,
            file_object,
            candidate,
        )
        downloaded = await source.download_tunnel_media(
            candidate,
            destination_dir=self.tunnel_files_dir,
            max_bytes=self.max_outbound_file_bytes,
        )
        temporary_path = Path(downloaded.path)
        try:
            stored_path = store_downloaded_file(
                temporary_path,
                self.tunnel_files_dir,
                filename_hint,
            )
        except BaseException:
            with contextlib.suppress(OSError):
                temporary_path.unlink()
            raise
        return FetchedMedia(
            path=stored_path,
            filename=stored_path.name,
            mime_type=downloaded.mime_type,
            size=downloaded.size,
            via=str(getattr(downloaded, "via", "gadget") or "gadget"),
        )

    async def _presentation(
        self,
        payload: Mapping[str, Any],
        raw: Mapping[str, Any],
    ) -> Optional[ReplyBatch]:
        if payload.get("role") == "user":
            return None
        presentation_id = payload.get("id") or payload.get("message_id") or raw.get("id")
        if not isinstance(presentation_id, str) or not presentation_id:
            return None
        owner_id = self.owner_provider()
        if not owner_id:
            return None
        kind_value = payload.get("kind") or payload.get("type") or ""
        kind = kind_value.strip().lower() if isinstance(kind_value, str) else ""
        if kind in SILENT_PRESENTATION_KINDS:
            return None
        if not self._claim("presentation:" + presentation_id):
            return None
        data_value = payload.get("data")
        data = data_value if isinstance(data_value, dict) else {}
        file_value = data.get("file")
        file_object = file_value if isinstance(file_value, dict) else {}
        label = ""
        for candidate in (
            payload.get("display_text"),
            file_object.get("label"),
            file_object.get("name"),
            file_object.get("filename"),
        ):
            if isinstance(candidate, str) and candidate.strip():
                label = candidate.strip()
                break
        safe_kind = _safe_log_kind(kind)
        candidates = presentation_url_candidates(payload)
        if kind == "external_link":
            url = candidates[0] if candidates else None
            if not url:
                shape = _safe_payload_structure(payload)[:2000]
                log.warning(
                    "presentation link has no URL (kind=%s, structure=%s)",
                    safe_kind,
                    shape,
                )
                return ReplyBatch(
                    owner_id=owner_id,
                    actions=(
                        OutboundAction(
                            text=_presentation_failure_text(
                                label,
                                None,
                                "external_link",
                            )
                        ),
                    ),
                    finish_typing=True,
                    source_id=presentation_id,
                )
            text = label + "\n" + url if label and label != url else url
            return ReplyBatch(
                owner_id=owner_id,
                actions=(OutboundAction(text=text),),
                finish_typing=True,
                source_id=presentation_id,
            )
        if kind not in {"image", "video", "audio", "file"}:
            notice = f"{label}：暂不支持此类内容" if label else "暂不支持此类内容"
            return ReplyBatch(
                owner_id=owner_id,
                actions=(OutboundAction(text=notice),),
                finish_typing=False,
                source_id=presentation_id,
            )
        if not candidates:
            shape = _safe_payload_structure(payload)[:2000]
            log.warning(
                "presentation media has no URL (kind=%s, structure=%s)",
                safe_kind,
                shape,
            )
            return None

        fetched: Optional[FetchedMedia] = None
        fallback_url: Optional[str] = None
        last_error = "unknown"
        last_host = "none"
        tunnel_attempted = False
        tunnel_own_vm = False
        tunnel_host = "none"
        tunnel_status: Optional[int] = None
        tunnel_error = "unknown"
        tunnel_fallback_status: Optional[int] = None
        tunnel_fallback_error: Optional[str] = None
        for candidate in candidates[:8]:
            host = _url_host(candidate) or "none"
            last_host = host
            internal_media = _is_muse_internal_media_host(host)
            owns_vm = self._tunnel_owns_url(candidate)
            if internal_media:
                tunnel_attempted = True
                tunnel_own_vm = owns_vm
                tunnel_host = host
                if not owns_vm or self.tunnel_media_source is None:
                    tunnel_error = "foreign_vm_host" if not owns_vm else "tunnel_unavailable"
                    tunnel_status = None
                    log.debug(
                        "presentation tunnel rejected (kind=%s, host=%s, own_vm=%s, error=%s)",
                        safe_kind,
                        host,
                        owns_vm,
                        tunnel_error,
                    )
                    continue
                try:
                    fetched = await self._download_tunnel_media(
                        candidate=candidate,
                        kind=kind,
                        label=label,
                        payload=payload,
                        data=data,
                        file_object=file_object,
                    )
                    log.info(
                        "presentation tunnel media delivered "
                        "(kind=%s, host=%s, status=200, via=%s, purpose=media)",
                        safe_kind,
                        host,
                        getattr(fetched, "via", "gadget") or "gadget",
                    )
                    break
                except Exception as exc:
                    tunnel_error = type(exc).__name__
                    raw_status = getattr(exc, "status", None)
                    tunnel_status = (
                        raw_status
                        if isinstance(raw_status, int) and not isinstance(raw_status, bool)
                        else None
                    )
                    fallback_status = getattr(exc, "fallback_status", None)
                    if isinstance(fallback_status, int) and not isinstance(
                        fallback_status, bool
                    ):
                        tunnel_fallback_status = fallback_status
                    fallback_error = getattr(exc, "fallback_error", None)
                    if isinstance(fallback_error, str) and fallback_error:
                        tunnel_fallback_error = fallback_error
                    log.debug(
                        "presentation tunnel fetch failed (kind=%s, host=%s, own_vm=True, status=%s, error=%s)",
                        safe_kind,
                        host,
                        tunnel_status if tunnel_status is not None else "none",
                        tunnel_error,
                    )
                    continue
            try:
                await self.media_fetcher.validate(candidate)
            except Exception as exc:
                last_error = type(exc).__name__
                log.debug(
                    "presentation candidate rejected (kind=%s, host=%s, error=%s)",
                    safe_kind,
                    host,
                    last_error,
                )
                continue
            if fallback_url is None and not _is_muse_internal_media_host(host):
                fallback_url = candidate
            filename_hint = self._presentation_filename_hint(
                kind,
                label,
                payload,
                data,
                file_object,
                candidate,
            )
            try:
                fetched = await self.media_fetcher.download(
                    candidate,
                    destination_dir=self.outbound_dir,
                    filename_hint=filename_hint,
                    max_bytes=self.max_outbound_file_bytes,
                )
                break
            except Exception as exc:
                last_error = type(exc).__name__
                log.debug(
                    "presentation candidate download failed (kind=%s, host=%s, error=%s)",
                    safe_kind,
                    host,
                    last_error,
                )
                continue

        if fetched is None:
            if tunnel_attempted:
                if tunnel_fallback_error:
                    log.warning(
                        "presentation tunnel media failed "
                        "(kind=%s, host=%s, own_vm=%s, status=%s, error=%s, "
                        "fallback_status=%s, fallback_error=%s, "
                        "fallback=push, purpose=media)",
                        safe_kind,
                        tunnel_host,
                        tunnel_own_vm,
                        tunnel_status if tunnel_status is not None else "none",
                        tunnel_error,
                        (
                            tunnel_fallback_status
                            if tunnel_fallback_status is not None
                            else "none"
                        ),
                        tunnel_fallback_error,
                    )
                else:
                    log.warning(
                        "presentation tunnel media failed "
                        "(kind=%s, host=%s, own_vm=%s, status=%s, error=%s, "
                        "fallback=push, purpose=media)",
                        safe_kind,
                        tunnel_host,
                        tunnel_own_vm,
                        tunnel_status if tunnel_status is not None else "none",
                        tunnel_error,
                    )
            else:
                shape = _safe_payload_structure(payload)[:2000]
                log.warning(
                    "presentation media unavailable (kind=%s, host=%s, error=%s, structure=%s)",
                    safe_kind,
                    last_host,
                    last_error,
                    shape,
                )
            if not fallback_url:
                return None
            return ReplyBatch(
                owner_id=owner_id,
                actions=(
                    OutboundAction(
                        text=_presentation_failure_text(
                            label,
                            fallback_url,
                            kind,
                        )
                    ),
                ),
                finish_typing=True,
                source_id=presentation_id,
            )

        media_kind = self._presentation_media_kind(kind, fetched)
        return ReplyBatch(
            owner_id=owner_id,
            actions=(
                OutboundAction(
                    file_path=fetched.path,
                    media_kind=media_kind,
                ),
            ),
            finish_typing=True,
            source_id=presentation_id,
        )


def _single_plain_text(message: Mapping[str, Any]) -> Optional[str]:
    items = message.get("item_list")
    if not isinstance(items, list) or len(items) != 1:
        return None
    item = items[0]
    if not isinstance(item, dict) or item.get("type") != 1 or item.get("ref_msg"):
        return None
    text_item = item.get("text_item")
    if not isinstance(text_item, dict):
        return None
    text = text_item.get("text")
    return text if isinstance(text, str) else None


def _replace_plain_text(message: Mapping[str, Any], replacement: str) -> Mapping[str, Any]:
    copied = dict(message)
    items = list(message.get("item_list") or [])
    item = dict(items[0])
    text_item = dict(item.get("text_item") or {})
    text_item["text"] = replacement
    item["text_item"] = text_item
    items[0] = item
    copied["item_list"] = items
    return copied


def _ambiguous_notice(reason: str) -> str:
    if reason in {"process_interrupted_while_sending", "send_outcome_unknown"}:
        return (
            "未能确认 Muse 是否收到这条消息；为避免重复执行，"
            "不会自动重发。请在 Muse 中查看本次请求。"
        )
    if reason in {"send_rejected_or_uncertain", "validation_failed"}:
        return "Muse 拒绝或未确认这条消息；为避免重复执行，不会自动重发。"
    if reason == "conversion_failed":
        return "这条消息转换或处理失败，未发送到 Muse。"
    return "消息发送结果未确认，不会自动重发。"


class BridgeCoordinator:
    def __init__(
        self,
        *,
        settings: Settings,
        ilink: IlinkClient,
        muse: MuseClient,
        inbox: DurableInbox,
        contexts: ContextStore,
        converter: MessageConverter,
        router: MuseReplyRouter,
        typing: TypingManager,
        quote_cache: JsonRecordStore,
        delivered_seen: Optional[SeenStore] = None,
        save_active_owner: bool = True,
    ) -> None:
        self.settings = settings
        self.ilink = ilink
        self.muse = muse
        self.inbox = inbox
        self.contexts = contexts
        self.converter = converter
        self.router = router
        self.typing = typing
        self.quote_cache = quote_cache
        self.delivered_seen = delivered_seen
        self._save_active_owner = save_active_owner
        self.outbound_queue: asyncio.Queue[Optional[ReplyBatch]] = asyncio.Queue(
            maxsize=2000
        )
        self.inbox_wake = asyncio.Event()
        self.active_owner_path = settings.wechat_dir / "active_owner.json"
        self.active_owner: Optional[str] = None
        if len(settings.wechat_owner_ids) == 1:
            self.active_owner = next(iter(settings.wechat_owner_ids))
        stored = read_json(self.active_owner_path, {})
        if isinstance(stored, dict):
            stored_owner = stored.get("owner_id")
            if stored_owner in settings.wechat_owner_ids:
                self.active_owner = stored_owner
        self.forwarding_enabled = False
        self.wechat_logged_in = True
        self.last_safe_error: Optional[str] = None
        self._failed_streams: Dict[str, None] = {}
        self._background_tasks: set = set()
        self._presentation_lock = asyncio.Lock()
        self._extra_health_provider: Optional[
            Callable[[], Mapping[str, Any]]
        ] = None

    def _muse_channel(self) -> str:
        value = getattr(self.muse, "active_channel", None)
        if not isinstance(value, str) or not value:
            value = getattr(self.muse, "backend_name", "unknown")
        return value if isinstance(value, str) and value else "unknown"

    def _was_inbound_delivered(self, message_id: str) -> bool:
        return bool(
            self.delivered_seen is not None
            and message_id in self.delivered_seen
        )

    def _record_inbound_delivered(self, message_id: str) -> bool:
        store = self.delivered_seen
        if store is None:
            return True
        store.add(message_id)
        try:
            store.save()
        except Exception as exc:
            log.warning(
                "WeChat inbound idempotency record could not be saved "
                "(message_id=%s, error=%s)",
                _safe_log_identifier(message_id),
                type(exc).__name__,
            )
            return False
        return True

    def set_active_owner(self, owner_id: str) -> None:
        if owner_id not in self.settings.wechat_owner_ids:
            return
        self.active_owner = owner_id
        if self._save_active_owner:
            atomic_write_json(
                self.active_owner_path,
                {"owner_id": owner_id, "updated_at": int(time.time())},
            )

    def owner_provider(self) -> Optional[str]:
        return self.active_owner if self.forwarding_enabled else None

    def enable_default_session_forwarding(self) -> None:
        self.forwarding_enabled = True
        if self.active_owner is None:
            if len(self.settings.wechat_owner_ids) == 1:
                self.set_active_owner(
                    next(iter(self.settings.wechat_owner_ids))
                )
            else:
                log.warning(
                    "MCP sent to the default WeChat session, but no active "
                    "owner is selected; the reply will not be forwarded until "
                    "a whitelisted WeChat owner sends a message"
                )

    def set_extra_health_provider(
        self,
        provider: Optional[Callable[[], Mapping[str, Any]]],
    ) -> None:
        self._extra_health_provider = provider

    def notify_incoming(
        self,
        entry: Mapping[str, Any],
        *,
        poll_return_at: Optional[float] = None,
    ) -> None:
        owner_id = entry.get("owner_id")
        message_id = entry.get("id")
        if not isinstance(owner_id, str) or not isinstance(message_id, str):
            return
        self.typing.begin(
            owner_id,
            message_id,
            poll_return_at=poll_return_at,
        )
        self.set_active_owner(owner_id)
        self.inbox_wake.set()

    async def _enqueue_batch(self, batch: ReplyBatch) -> None:
        await self.outbound_queue.put(batch)
        self.router.log_done_delivery_timing(batch, "outbound_enqueued")

    @staticmethod
    def _is_media_presentation(event: Mapping[str, Any]) -> bool:
        if event.get("event") != "delta.presentation":
            return False
        payload = event.get("payload")
        payload_map = payload if isinstance(payload, dict) else {}
        kind = payload_map.get("kind") or payload_map.get("type")
        normalized = kind.strip().lower() if isinstance(kind, str) else ""
        return normalized in MEDIA_PRESENTATION_KINDS

    def _schedule_media_presentation(self, event: Mapping[str, Any]) -> None:
        task = asyncio.create_task(
            self._process_media_presentation(event),
            name="muse-presentation",
        )
        self._background_tasks.add(task)
        task.add_done_callback(self._background_tasks.discard)

    async def _process_media_presentation(
        self,
        event: Mapping[str, Any],
    ) -> None:
        try:
            async with self._presentation_lock:
                batch = await self.router.handle_event(event)
                if batch is not None:
                    await self._enqueue_batch(batch)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.warning(
                "presentation processing failed (%s)",
                type(exc).__name__,
            )

    async def wait_background_tasks(self) -> None:
        while self._background_tasks:
            tasks = tuple(
                task for task in self._background_tasks if not task.done()
            )
            if not tasks:
                self._background_tasks.clear()
                break
            await asyncio.gather(*tasks, return_exceptions=True)
            self._background_tasks.difference_update(
                task for task in tasks if task.done()
            )

    async def stop_background_tasks(self) -> None:
        tasks = tuple(self._background_tasks)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._background_tasks.difference_update(tasks)

    def next_stream_flush_delay(self) -> Optional[float]:
        deadline = self.router.next_stream_deadline()
        if deadline is None:
            return None
        return max(0.0, deadline - self.router.stream_now())

    async def flush_due_streams(self) -> None:
        for batch in self.router.flush_due_streams():
            await self._enqueue_batch(batch)

    async def handle_muse_event(self, event: Mapping[str, Any]) -> None:
        typing_owner = self.active_owner
        final_reply_event = False
        if typing_owner:
            final_reply_event = self.typing.observe(typing_owner, event)
        self.router.abort_streams_before_event(event)
        for partial in self.router.flush_streams_before_event(event):
            await self._enqueue_batch(partial)
        if (
            self._is_media_presentation(event)
            and self.owner_provider() is not None
        ):
            self._schedule_media_presentation(event)
            return
        batch = await self.router.handle_event(event)
        if batch is not None:
            await self._enqueue_batch(batch)
        elif final_reply_event and typing_owner and not self.forwarding_enabled:
            self.typing.finish(typing_owner, count=1)

    def _remember_failed_stream(self, message_id: str) -> None:
        if not message_id:
            return
        self._failed_streams.pop(message_id, None)
        self._failed_streams[message_id] = None
        while len(self._failed_streams) > 500:
            self._failed_streams.pop(next(iter(self._failed_streams)), None)

    async def _send_batch(self, batch: ReplyBatch) -> bool:
        succeeded = True
        failure_name = ""
        media_result = None
        first_send_started = False
        done_send_started = False
        quote_entries: List[Tuple[str, Dict[str, Any]]] = []
        debug_entries: List[Tuple[str, Dict[str, Any]]] = []
        reply_key = ""
        final_reply = False
        if batch.source_id:
            candidate_key = "assistant:" + batch.source_id
            existing = self.router.outbound_seen.get(candidate_key)
            if batch.streamed or isinstance(existing, dict):
                reply_key = candidate_key
                final_reply = (not batch.streamed) or batch.stream_final
                if final_reply:
                    record = (
                        dict(existing)
                        if isinstance(existing, dict)
                        else {"handled_at": self.router._clock()}
                    )
                    record["state"] = "sending"
                    record["started_at"] = int(time.time())
                    self.router.outbound_seen.put(reply_key, record)

        def mark_first_send_start() -> bool:
            nonlocal first_send_started
            is_first = (
                not first_send_started
                and batch.streamed
                and batch.stream_first
            )
            if is_first:
                first_send_started = True
                self.router.log_stream_delivery_timing(
                    batch.source_id,
                    "first_send_start",
                    batch.stream_started_at,
                )
            return is_first

        def mark_first_send_return(is_first: bool) -> None:
            if is_first:
                self.router.log_stream_delivery_timing(
                    batch.source_id,
                    "first_send_return",
                    batch.stream_started_at,
                )

        def mark_done_send_start() -> bool:
            nonlocal done_send_started
            is_first_done_send = (
                not done_send_started and batch.done_received_at is not None
            )
            if is_first_done_send:
                done_send_started = True
                self.router.log_done_delivery_timing(
                    batch,
                    "done_send_start",
                )
            return is_first_done_send

        def mark_done_send_return(is_done_send: bool) -> None:
            if is_done_send:
                self.router.log_done_delivery_timing(
                    batch,
                    "done_send_return",
                )

        for action in batch.actions:
            if action.text:
                for part in split_message(
                    wechat_codes_to_unicode(action.text)
                ):
                    is_first_send = mark_first_send_start()
                    is_done_send = mark_done_send_start()
                    try:
                        sent = await self.ilink.send_text(batch.owner_id, part)
                    except Exception as exc:
                        failure_name = type(exc).__name__
                        log.warning("WeChat text delivery failed (%s)", type(exc).__name__)
                        succeeded = False
                        break
                    finally:
                        mark_first_send_return(is_first_send)
                        mark_done_send_return(is_done_send)
                    debug_entries.append(("wechat_outbound", {"text": part}))
                    if sent.server_message_id:
                        quote_entries.append(
                            (
                                sent.server_message_id,
                                {
                                    "body": part,
                                    "kind": "text",
                                    "created_at": int(time.time()),
                                },
                            )
                        )
                if not succeeded:
                    break
            if action.file_path is not None:
                is_first_send = mark_first_send_start()
                is_done_send = mark_done_send_start()
                try:
                    media_result = await self.ilink.send_media(
                        batch.owner_id,
                        action.file_path,
                        media_kind=action.media_kind,
                    )
                except Exception as exc:
                    failure_name = type(exc).__name__
                    log.warning("WeChat media delivery failed (%s)", type(exc).__name__)
                    succeeded = False
                    break
                finally:
                    mark_first_send_return(is_first_send)
                    mark_done_send_return(is_done_send)
                debug_entries.append(
                    (
                        "wechat_outbound",
                        {
                            "file": action.file_path.name,
                            "media_kind": action.media_kind,
                        },
                    )
                )
                if media_result.server_message_id:
                    quote_entries.append(
                        (
                            media_result.server_message_id,
                            {
                                "body": action.file_path.name,
                                "kind": "file",
                                "created_at": int(time.time()),
                            },
                        )
                    )
        if reply_key:
            existing = self.router.outbound_seen.get(reply_key)
            record = (
                dict(existing)
                if isinstance(existing, dict)
                else {"handled_at": self.router._clock()}
            )
            if succeeded:
                if final_reply:
                    record["state"] = "sent"
                    record["sent_at"] = int(time.time())
                    self.router.outbound_seen.put(reply_key, record)
            else:
                record["state"] = "ambiguous"
                record["reason"] = "wechat_send_failed"
                record["ambiguous_at"] = int(time.time())
                self.router.outbound_seen.put(reply_key, record)
                log.warning(
                    "WeChat outbound delivery ambiguous "
                    "(reply_id=%s, channel=wechat, result=ambiguous, error=%s)",
                    _safe_log_identifier(batch.source_id),
                    failure_name or "UnknownError",
                )
        if succeeded and batch.done_received_at is not None:
            self.router.log_done_delivery_timing(
                batch,
                "done_tail_sent" if batch.actions else "done_finalized",
            )
        if succeeded and batch.streamed and batch.stream_final:
            self.router.log_stream_delivery_timing(
                batch.source_id,
                "tail_sent",
                batch.stream_started_at,
            )
        if succeeded and batch.replace_choices:
            self.router.activate_choices(
                batch.owner_id,
                batch.activate_choices,
                batch.source_id,
            )
        if batch.finish_typing:
            self.typing.finish(batch.owner_id, count=1)
        for key, value in quote_entries:
            self.quote_cache.put(key, value)
        for direction, payload in debug_entries:
            debug_payload(direction, batch.source_id, payload)
        return succeeded

    async def outbound_worker(self) -> None:
        while True:
            batch = await self.outbound_queue.get()
            if batch is None:
                self.outbound_queue.task_done()
                break
            self.router.log_done_delivery_timing(
                batch,
                "outbound_dequeued",
            )
            try:
                if batch.source_id and batch.source_id in self._failed_streams:
                    self.router.log_done_delivery_timing(
                        batch,
                        "done_skipped_failed",
                    )
                    if batch.finish_typing:
                        self.typing.finish(batch.owner_id, count=1)
                    continue
                if (
                    batch.streamed
                    and not batch.stream_final
                    and not self.router.stream_partial_allowed(batch.source_id)
                ):
                    continue
                succeeded = await self._send_batch(batch)
                if not succeeded and batch.streamed:
                    self._remember_failed_stream(batch.source_id)
                    self.router.abort_stream_batch(batch.source_id)
                    log.warning(
                        "reply stream halted after WeChat delivery failure (reply_id=%s, final=%s)",
                        _safe_log_identifier(batch.source_id),
                        batch.stream_final,
                    )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.warning(
                    "WeChat outbound batch failed unexpectedly; suppressing retry "
                    "(reply_id=%s, result=ambiguous, error=%s)",
                    _safe_log_identifier(batch.source_id or "none"),
                    type(exc).__name__,
                )
                if batch.source_id:
                    reply_key = "assistant:" + batch.source_id
                    existing = self.router.outbound_seen.get(reply_key)
                    if (
                        isinstance(existing, dict)
                        and existing.get("state") in {"claimed", "sending"}
                    ):
                        record = dict(existing)
                        record["state"] = "ambiguous"
                        record["reason"] = "outbound_worker_exception"
                        record["ambiguous_at"] = int(time.time())
                        try:
                            self.router.outbound_seen.put(reply_key, record)
                        except Exception as state_exc:
                            log.warning(
                                "WeChat outbound ambiguous state could not be "
                                "persisted (reply_id=%s, error=%s)",
                                _safe_log_identifier(batch.source_id),
                                type(state_exc).__name__,
                            )
                if batch.streamed and batch.source_id:
                    self._remember_failed_stream(batch.source_id)
                    self.router.abort_stream_batch(batch.source_id)
                if batch.finish_typing:
                    self.typing.finish(batch.owner_id, count=1)
            finally:
                self.outbound_queue.task_done()

    async def enqueue_notice(self, owner_id: str, text: str) -> None:
        if owner_id not in self.settings.wechat_owner_ids:
            return
        await self._enqueue_batch(
            ReplyBatch(
                owner_id=owner_id,
                actions=(OutboundAction(text=text),),
            )
        )

    async def announce_recovered_ambiguous(self) -> None:
        for item in self.inbox.ambiguous_to_notify():
            owner_id = item.get("owner_id")
            if isinstance(owner_id, str) and owner_id in self.settings.wechat_owner_ids:
                await self.enqueue_notice(
                    owner_id,
                    _ambiguous_notice(str(item.get("reason") or "")),
                )
            self.inbox.mark_ambiguous_notified(str(item["id"]))

    def health_snapshot(self) -> Dict[str, Any]:
        counts = self.inbox.counts()
        queue_pending = counts["pending"]
        queue_limit = self.inbox.max_pending
        outbound_limit = self.outbound_queue.maxsize
        outbound_records = [
            value
            for key, value in self.router.outbound_seen.items()
            if key.startswith("assistant:") and isinstance(value, dict)
        ]
        snapshot: Dict[str, Any] = {
            "ok": True,
            "wechat_logged_in": self.wechat_logged_in,
            "muse_connected": self.muse.connected,
            "muse_status": self.muse.status,
            "muse_vm_id": self.muse.vm_id_current,
            "last_safe_error": self.last_safe_error,
            "queue_pending": queue_pending,
            "queue_pending_limit": queue_limit,
            "queue_pending_remaining": max(0, queue_limit - queue_pending),
            "queue_backpressure": queue_pending >= queue_limit,
            "queue_ambiguous": counts["ambiguous"],
            "queue_ambiguous_limit": self.inbox.max_ambiguous,
            "typing_pending": self.typing.pending_count(),
            "outbound_queue": self.outbound_queue.qsize(),
            "outbound_queue_limit": outbound_limit,
            "outbound_queue_remaining": max(
                0, outbound_limit - self.outbound_queue.qsize()
            ),
            "outbound_in_flight": sum(
                1
                for value in outbound_records
                if value.get("state") in {"claimed", "sending"}
            ),
            "outbound_ambiguous": sum(
                1
                for value in outbound_records
                if value.get("state") == "ambiguous"
            ),
            "outbound_seen_limit": self.router.outbound_seen.max_items,
        }
        health_getter = getattr(self.muse, "health", None)
        if callable(health_getter):
            with contextlib.suppress(Exception):
                details = health_getter()
                if isinstance(details, dict):
                    for key in (
                        "muse_backend",
                        "muse_backend_degraded",
                        "muse_auth_state",
                        "muse_chat_channel",
                        "muse_chat_channel_reason",
                        "muse_last_failure_stage",
                        "muse_last_failure_status",
                        "muse_next_retry_s",
                        "muse_chat_fallback",
                        "muse_chat_fallback_active",
                        "muse_chat_fallback_degraded",
                        "muse_chat_fallback_auth_state",
                        "muse_chat_fallback_last_keepalive_at",
                        "muse_chat_fallback_retry_delay_s",
                        "muse_chat_fallback_session",
                        "muse_chat_primary_status",
                        "muse_chat_primary_degraded",
                        "muse_chat_primary_last_failure_stage",
                        "muse_chat_primary_last_failure_status",
                        "muse_chat_primary_next_retry_s",
                        "muse_chat_fallback_status",
                        "muse_chat_fallback_last_failure_stage",
                        "muse_chat_fallback_last_failure_status",
                        "muse_chat_fallback_next_retry_s",
                        "muse_web_last_keepalive_at",
                        "muse_web_retry_delay_s",
                        "muse_media_fallback",
                        "muse_media_fallback_degraded",
                        "muse_media_fallback_auth_state",
                        "muse_media_fallback_last_keepalive_at",
                        "muse_media_fallback_retry_delay_s",
                        "muse_media_fallback_session",
                    ):
                        if key in details:
                            snapshot[key] = details[key]
        snapshot.setdefault(
            "muse_backend",
            getattr(self.muse, "backend_name", "unknown"),
        )
        snapshot["muse_backend_degraded"] = bool(
            snapshot.get("muse_backend_degraded", False)
        )
        snapshot["degraded"] = bool(
            snapshot["muse_backend_degraded"]
            or snapshot.get("muse_media_fallback_degraded", False)
        )
        if self._extra_health_provider is not None:
            try:
                extra = self._extra_health_provider()
            except Exception as exc:
                log.warning(
                    "extra health provider failed (%s)",
                    type(exc).__name__,
                )
                extra = {}
            if isinstance(extra, Mapping):
                for key, value in extra.items():
                    if (
                        isinstance(key, str)
                        and key.startswith("mcp_")
                        and not isinstance(value, (dict, list))
                    ):
                        snapshot[key] = value
        return snapshot

    async def inbox_worker(self, stop: asyncio.Event) -> None:
        while not stop.is_set():
            pending = self.inbox.list_pending()
            if not pending:
                self.inbox_wake.clear()
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(self.inbox_wake.wait(), timeout=1.0)
                continue
            if not self.muse.connected:
                try:
                    await asyncio.wait_for(self.muse.wait_connected(), timeout=1.0)
                except asyncio.TimeoutError:
                    continue
                continue
            item = pending[0]
            owner_id = str(item.get("owner_id") or "")
            message_id = str(item.get("id") or "")
            message = item.get("message")
            if (
                not owner_id
                or owner_id not in self.settings.wechat_owner_ids
                or not message_id
                or not isinstance(message, dict)
            ):
                self.inbox.mark_sent(message_id)
                continue
            if self._was_inbound_delivered(message_id):
                log.info(
                    "WeChat inbound duplicate already delivered; dropping "
                    "(message_id=%s, channel=%s, purpose=chat)",
                    _safe_log_identifier(message_id),
                    self._muse_channel(),
                )
                self.inbox.mark_sent(message_id)
                self.typing.finish(owner_id, message_id)
                continue
            plain_text = _single_plain_text(message)
            resolution: Optional[ChoiceResolution] = None
            send_message: Mapping[str, Any] = message
            if plain_text is not None:
                resolution = self.router.resolve_user_choice(owner_id, plain_text)
                if resolution.error:
                    await self.enqueue_notice(owner_id, resolution.error)
                    self.typing.note_forward_complete(
                        owner_id,
                        message_id,
                        outcome="choice_error",
                    )
                    self.inbox.mark_sent(message_id)
                    self.typing.finish(owner_id, message_id)
                    continue
                if resolution.text is not None and resolution.text != plain_text:
                    send_message = _replace_plain_text(message, resolution.text)
            claimed = self.inbox.claim(message_id)
            if claimed is None:
                continue
            debug_payload("wechat_inbound", message_id, message)
            summary = message_summary(message)
            if summary:
                for alias in message_identifier_aliases(message):
                    self.quote_cache.put(
                        alias,
                        {
                            "body": summary,
                            "kind": "inbound",
                            "created_at": int(time.time()),
                        },
                    )
            choice_consumed = bool(resolution and resolution.consumed)
            try:
                device_id = self.muse.device_id_current
                converted: ConvertedMessage = await self.converter.convert(
                    send_message,
                    session_id=self.settings.muse_session_id,
                    device_id=device_id,
                    quote_lookup=self.quote_cache.get,
                )
                if not self.muse.connected:
                    self.inbox.release(message_id)
                    continue
                self.forwarding_enabled = True
                try:
                    ack = await self.muse.send_message(
                        converted.text,
                        converted.images,
                    )
                except MuseUnavailable:
                    self.inbox.release(message_id)
                    continue
                except MuseValidationError:
                    self.inbox.mark_ambiguous(message_id, "validation_failed")
                    await self._notify_and_mark(message_id, owner_id, "validation_failed")
                    if choice_consumed:
                        self.router.clear_choices()
                    continue
                except MuseSendRejected:
                    self.inbox.mark_ambiguous(message_id, "send_rejected_or_uncertain")
                    await self._notify_and_mark(message_id, owner_id, "send_rejected_or_uncertain")
                    if choice_consumed:
                        self.router.clear_choices()
                    continue
                except MuseSendUncertain:
                    self.inbox.mark_ambiguous(message_id, "send_outcome_unknown")
                    await self._notify_and_mark(message_id, owner_id, "send_outcome_unknown")
                    if choice_consumed:
                        self.router.clear_choices()
                    continue
                ack_message_id = getattr(ack, "message_id", None)
                if isinstance(ack_message_id, str) and ack_message_id:
                    self.typing.note_outbound(owner_id, ack_message_id)
                self.typing.note_forward_complete(
                    owner_id,
                    message_id,
                    outcome="ok",
                )
                delivered_persisted = self._record_inbound_delivered(message_id)
                if not delivered_persisted:
                    self.inbox.mark_ambiguous(
                        message_id,
                        "delivered_state_persist_failed",
                    )
                    self.inbox.mark_ambiguous_notified(message_id)
                    self.typing.finish(owner_id, message_id)
                    log.warning(
                        "WeChat inbound ACK was received but its durable "
                        "idempotency record could not be saved; suppressing retry "
                        "(message_id=%s, result=ambiguous, reason=delivered_state_persist_failed)",
                        _safe_log_identifier(message_id),
                    )
                    continue
                self.inbox.mark_sent(message_id)
                if choice_consumed:
                    self.router.clear_choices()
                log.info(
                    "inbound message accepted by Muse "
                    "(ack present, channel=%s, purpose=chat)",
                    self._muse_channel(),
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.warning("inbound conversion failed (%s)", type(exc).__name__)
                self.inbox.mark_ambiguous(message_id, "conversion_failed")
                await self._notify_and_mark(message_id, owner_id, "conversion_failed")
                if choice_consumed:
                    self.router.clear_choices()

    async def _notify_and_mark(self, message_id: str, owner_id: str, reason: str) -> None:
        log.warning(
            "WeChat inbound delivery ambiguous "
            "(message_id=%s, channel=%s, purpose=chat, reason=%s)",
            _safe_log_identifier(message_id),
            self._muse_channel(),
            reason,
        )
        self.typing.note_forward_complete(
            owner_id,
            message_id,
            outcome=reason,
        )
        await self.enqueue_notice(owner_id, _ambiguous_notice(reason))
        self.inbox.mark_ambiguous_notified(message_id)
        self.typing.finish(owner_id, message_id)

    async def proactive_push(
        self,
        *,
        text: str = "",
        file_path: Optional[str] = None,
        owner_id: Optional[str] = None,
        media_kind: str = "auto",
    ) -> Dict[str, Any]:
        chosen_owner = owner_id or self.active_owner
        if not chosen_owner:
            raise ValueError("no acting owner is configured")
        if chosen_owner not in self.settings.wechat_owner_ids:
            raise ValueError("owner is not in WECHAT_OWNER_IDS")
        if not text.strip() and not file_path:
            raise ValueError("text or file is required")
        token = self.contexts.context_token(chosen_owner)
        if not token:
            raise ContextTokenError("context_token_missing")
        resolved_file: Optional[Path] = None
        if file_path:
            resolved_file = self.router.file_policy.resolve(file_path)
            if resolved_file.stat().st_size > self.settings.max_outbound_file_bytes:
                raise ValueError("file exceeds outbound size limit")
        parts = 0
        if text:
            for segment in split_message(wechat_codes_to_unicode(text)):
                await self.ilink.send_text(
                    chosen_owner,
                    segment,
                    context_token=token,
                    require_context=True,
                )
                parts += 1
        if resolved_file is not None:
            await self.ilink.send_media(
                chosen_owner,
                resolved_file,
                media_kind=media_kind,
                context_token=token,
                require_context=True,
            )
            parts += 1
        return {"ok": True, "parts": parts}

