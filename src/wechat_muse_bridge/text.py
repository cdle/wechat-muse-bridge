"""Text-level bridge rules: segmentation, choices, widgets, quotes, file markers."""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

from uniseg.graphemecluster import grapheme_clusters

CIRCLED_NUMBERS = (
    "①②③④⑤⑥⑦⑧⑨⑩⑪⑫⑬⑭⑮⑯⑰⑱⑲⑳"
    "㉑㉒㉓㉔㉕㉖㉗㉘㉙㉚㉛㉜㉝㉞㉟"
    "㊱㊲㊳㊴㊵㊶㊷㊸㊹㊺㊻㊼㊽㊾㊿"
)

_WIDGET_RE = re.compile(r"\[\[hatch_widget:([^\]\s]+)\]\]")
_FILE_MARKER_RE = re.compile(r"\[\[wechat-file:([^\]\r\n]+)\]\]")
_CONTROL_RE = re.compile(r"[\x00-\x08\x0b-\x1f\x7f-\x9f]")


def split_message(text: str, limit: int = 2000) -> List[str]:
    """Split into chunks by extended grapheme clusters, never by code point."""
    if limit <= 0:
        raise ValueError("limit must be positive")
    if not text:
        return []
    clusters = list(grapheme_clusters(text))
    return ["".join(clusters[index : index + limit]) for index in range(0, len(clusters), limit)]


def option_mark(number: int) -> str:
    if number <= 0:
        raise ValueError("option number must be positive")
    if number <= len(CIRCLED_NUMBERS):
        return CIRCLED_NUMBERS[number - 1]
    return f"{number}."


def parse_option_number(text: str) -> Optional[int]:
    value = _CONTROL_RE.sub("", text).strip()
    if not value:
        return None
    if len(value) == 1:
        position = CIRCLED_NUMBERS.find(value)
        if position >= 0:
            return position + 1
    normalized = value
    try:
        import unicodedata

        normalized = unicodedata.normalize("NFKC", value)
    except Exception:
        normalized = value
    if normalized.isascii() and normalized.isdigit() and len(normalized) <= 6:
        number = int(normalized)
        return number if number > 0 else None
    return None


def _record(value: Any) -> Optional[Dict[str, Any]]:
    return value if isinstance(value, dict) else None


def _text_value(value: Any) -> str:
    return value.strip() if isinstance(value, str) else ""


def _clean_visible(text: str) -> str:
    return _CONTROL_RE.sub("", text)


def muse_app_notice(content: Optional[Mapping[str, Any]], content_type: str = "内容") -> str:
    kind = _text_value(content.get("kind")) or _text_value(content.get("type")) if content else ""
    prefix = f"{kind} - " if kind else ""
    return f"【{prefix}此{content_type}请在 Muse App 中查看】"


@dataclass(frozen=True)
class RenderedReply:
    text: str
    options: Tuple[str, ...]


class WidgetRegistry:
    """Remember option widgets and expand ``[[hatch_widget:ID]]`` placeholders."""

    def __init__(self, max_widgets: int = 256) -> None:
        self._widgets: Dict[str, Dict[str, Any]] = {}
        self.max_widgets = max_widgets

    def observe(self, event: Mapping[str, Any]) -> None:
        payload = _record(event.get("payload")) or {}
        widgets = payload.get("widgets")
        if not isinstance(widgets, list):
            return
        for value in widgets:
            widget = _record(value)
            if not widget:
                continue
            widget_id = widget.get("widget_id")
            if not isinstance(widget_id, str) or not widget_id:
                continue
            data = _record(widget.get("data")) or {}
            options = data.get("options")
            valid = (
                widget.get("kind") == "option"
                and isinstance(options, list)
                and 0 < len(options) <= 100
                and all(isinstance(option, str) and option.strip() for option in options)
            )
            self._widgets[widget_id] = {
                "kind": _text_value(widget.get("kind")) or _text_value(widget.get("type")),
                "options": tuple(options) if valid else None,
            }
            if len(self._widgets) > self.max_widgets:
                self._widgets.pop(next(iter(self._widgets)))

    def render(self, text: str) -> RenderedReply:
        options: List[str] = []
        rendered: Dict[str, str] = {}

        def replace(match: re.Match[str]) -> str:
            widget_id = match.group(1)
            if widget_id in rendered:
                return rendered[widget_id]
            widget = self._widgets.get(widget_id)
            choices = widget.get("options") if widget else None
            if not choices:
                notice = muse_app_notice(widget, "交互内容")
                rendered[widget_id] = notice
                return notice
            lines: List[str] = []
            for choice in choices:
                options.append(choice)
                single_line = re.sub(r"\s*\n\s*", " ", choice).strip()
                lines.append(f"{option_mark(len(options))} {single_line}")
            output = "\n".join(lines)
            rendered[widget_id] = output
            return output

        return RenderedReply(text=_WIDGET_RE.sub(replace, text), options=tuple(options))

    def reset(self) -> None:
        self._widgets.clear()


@dataclass(frozen=True)
class ChoiceResolution:
    text: Optional[str] = None
    error: Optional[str] = None
    consumed: bool = False


def resolve_choice(text: str, active_choices: Sequence[str]) -> ChoiceResolution:
    number = parse_option_number(text) if active_choices else None
    if number is None:
        return ChoiceResolution(text=text.strip(), consumed=bool(active_choices))
    if number > len(active_choices):
        return ChoiceResolution(error=f"请回复 1–{len(active_choices)} 选择，或直接输入文字。")
    return ChoiceResolution(text=active_choices[number - 1], consumed=True)


class FileNotAllowed(ValueError):
    pass


class FilePolicy:
    """Resolve outbound paths and reject traversal, symlink escapes, and devices."""

    def __init__(self, allowed_roots: Iterable[Path]) -> None:
        roots: List[Path] = []
        seen = set()
        for root in allowed_roots:
            resolved = root.expanduser().resolve(strict=False)
            if resolved not in seen:
                roots.append(resolved)
                seen.add(resolved)
        if not roots:
            raise ValueError("at least one allowed root is required")
        self._roots = tuple(roots)

    @property
    def roots(self) -> Tuple[Path, ...]:
        return self._roots

    def resolve(self, raw_path: str, *, require_file: bool = True) -> Path:
        if not isinstance(raw_path, str):
            raise FileNotAllowed("invalid path")
        candidate = raw_path.strip()
        if not candidate or "\x00" in candidate or "\n" in candidate or "\r" in candidate:
            raise FileNotAllowed("invalid path")
        path = Path(candidate).expanduser()
        if not path.is_absolute():
            path = self._roots[0] / path
        try:
            resolved = path.resolve(strict=require_file)
        except (OSError, RuntimeError) as exc:
            raise FileNotAllowed("file does not exist") from exc
        if not any(
            resolved == root or root in resolved.parents for root in self._roots
        ):
            raise FileNotAllowed("path is outside allowed roots")
        if require_file and not resolved.is_file():
            raise FileNotAllowed("path is not a regular file")
        return resolved


@dataclass(frozen=True)
class MarkerExtraction:
    remaining_text: str
    paths: Tuple[str, ...]


def extract_file_markers(text: str) -> MarkerExtraction:
    paths = tuple(match.group(1).strip() for match in _FILE_MARKER_RE.finditer(text))
    remaining = _FILE_MARKER_RE.sub("", text)
    remaining = re.sub(r"[ \t]+\n", "\n", remaining)
    remaining = re.sub(r"\n{3,}", "\n\n", remaining).strip()
    return MarkerExtraction(remaining_text=remaining, paths=paths)


def _nth_index(text: str, value: str, occurrence: int, start: int = 0) -> int:
    if not value or not isinstance(occurrence, int) or occurrence < 0:
        return -1
    position = start
    for current in range(occurrence + 1):
        position = text.find(value, position)
        if position < 0:
            return -1
        if current < occurrence:
            position += len(value)
    return position


def resolve_partial_quote(full_text: str, partial: Mapping[str, Any]) -> Optional[str]:
    start_marker = partial.get("start")
    end_marker = partial.get("end")
    start_occurrence = partial.get("startindex", 0)
    end_occurrence = partial.get("endindex", 0)
    if not isinstance(start_marker, str) or not start_marker:
        return None
    if not isinstance(end_marker, str) or not end_marker:
        return None
    if not isinstance(start_occurrence, int) or not isinstance(end_occurrence, int):
        return None
    candidates: List[str] = []
    for relative in (False, True):
        start_at = _nth_index(full_text, start_marker, start_occurrence)
        if start_at < 0:
            continue
        end_from = start_at + len(start_marker) if relative else 0
        end_at = _nth_index(full_text, end_marker, end_occurrence, end_from)
        if end_at < start_at:
            continue
        value = full_text[start_at : end_at + len(end_marker)]
        if value not in candidates:
            candidates.append(value)
    expected = partial.get("quotemd5")
    if isinstance(expected, str) and expected:
        for candidate in candidates:
            if hashlib.md5(candidate.encode("utf-8"), usedforsecurity=False).hexdigest() == expected.lower():
                return candidate
        return None
    return candidates[0] if candidates else None


def _item_summary(item: Any) -> str:
    item_map = _record(item)
    if not item_map:
        return ""
    item_type = item_map.get("type")
    if item_type == 1:
        text = _record(item_map.get("text_item")) or {}
        value = text.get("text")
        return value if isinstance(value, str) else ""
    if item_type == 2:
        return "[图片]"
    if item_type == 3:
        voice = _record(item_map.get("voice_item")) or {}
        value = voice.get("text")
        return f"[语音] {value}" if isinstance(value, str) and value.strip() else "[语音]"
    if item_type == 4:
        file_item = _record(item_map.get("file_item")) or {}
        name = _text_value(file_item.get("file_name"))
        return f"[文件] {name}" if name else "[文件]"
    if item_type == 5:
        return "[视频]"
    return "[其他消息]" if item_type is not None else ""


def message_summary(message: Mapping[str, Any]) -> str:
    items = message.get("item_list")
    if not isinstance(items, list):
        return ""
    parts = [_item_summary(item) for item in items]
    return "\n".join(part for part in parts if part).strip()


def message_identifier_aliases(message: Mapping[str, Any]) -> Tuple[str, ...]:
    aliases: List[str] = []
    top_level = message.get("message_id")
    if top_level is not None and str(top_level).strip():
        aliases.append(str(top_level).strip())
    items = message.get("item_list")
    if isinstance(items, list):
        for item in items:
            if not isinstance(item, dict):
                continue
            item_id = item.get("msg_id")
            if item_id is not None and str(item_id).strip():
                alias = str(item_id).strip()
                if alias not in aliases:
                    aliases.append(alias)
    return tuple(aliases)


def render_quote(
    ref_msg: Mapping[str, Any],
    lookup: Callable[[str], Optional[Mapping[str, Any]]],
) -> str:
    """Reconstruct a quoted message from inline fields or the local cache."""
    reference_id = _text_value(ref_msg.get("svr_id"))
    inline_item = _record(ref_msg.get("message_item"))
    if not reference_id and inline_item:
        reference_id = _text_value(inline_item.get("msg_id"))
    parts: List[str] = []
    title = _text_value(ref_msg.get("title"))
    if title:
        parts.append(title)
    inline_summary = _item_summary(inline_item)
    if inline_summary:
        parts.append(inline_summary)
    cached = lookup(reference_id) if reference_id else None
    full_text = _text_value(cached.get("body")) if cached else ""
    if not inline_summary and full_text:
        partial = _record(ref_msg.get("partial_text"))
        selected = resolve_partial_quote(full_text, partial) if partial else None
        parts.append(selected or full_text)
    elif not parts and not inline_summary:
        parts.append("原消息内容暂不可用")
    return "[引用]\n" + "\n".join(part for part in parts if part)


def transcript_text(value: Any, message_id: Optional[str] = None) -> str:
    if isinstance(value, str):
        return value
    transcript = _record(value)
    if not transcript:
        return ""
    messages = transcript.get("messages")
    if not isinstance(messages, list):
        return ""
    selected: Optional[Mapping[str, Any]] = None
    for raw in messages:
        message = _record(raw)
        if not message or message.get("role") != "assistant":
            continue
        if message_id and message.get("id") != message_id:
            continue
        selected = message
    if not selected or not isinstance(selected.get("content"), list):
        return ""
    parts: List[str] = []
    for raw in selected["content"]:
        item = _record(raw)
        if item and item.get("type") == "text" and isinstance(item.get("text"), str):
            parts.append(item["text"])
    return "\n".join(parts)

