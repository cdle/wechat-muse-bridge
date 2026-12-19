"""WeChat bracketed emoticon codes and Unicode emoji conversion.

The official iLink protocol has no native emoticon item: built-in WeChat
emoticons arrive and leave as text.  Convert only complete, known bracketed
codes and leave Markdown code spans and fenced code blocks untouched.
"""

from __future__ import annotations

import re
from typing import List, Mapping, Optional, Tuple


WECHAT_EMOJI_CODES: Mapping[str, str] = {
    "[微笑]": "🙂",
    "[撇嘴]": "😒",
    "[色]": "😍",
    "[发呆]": "😳",
    "[得意]": "😎",
    "[流泪]": "😭",
    "[害羞]": "☺️",
    "[闭嘴]": "🤐",
    "[睡]": "😴",
    "[大哭]": "😭",
    "[尴尬]": "😅",
    "[发怒]": "😠",
    "[调皮]": "😜",
    "[呲牙]": "😁",
    "[惊讶]": "😲",
    "[难过]": "😞",
    "[冷汗]": "😰",
    "[抓狂]": "😫",
    "[吐]": "🤮",
    "[偷笑]": "🤭",
    "[愉快]": "😄",
    "[白眼]": "🙄",
    "[傲慢]": "😤",
    "[饥饿]": "😋",
    "[困]": "😪",
    "[惊恐]": "😱",
    "[流汗]": "😅",
    "[憨笑]": "😁",
    "[悠闲]": "😌",
    "[奋斗]": "💪",
    "[咒骂]": "🤬",
    "[疑问]": "❓",
    "[嘘]": "🤫",
    "[晕]": "😵",
    "[折磨]": "😣",
    "[衰]": "😩",
    "[骷髅]": "💀",
    "[敲打]": "👊",
    "[再见]": "👋",
    "[擦汗]": "😅",
    "[抠鼻]": "👃",
    "[鼓掌]": "👏",
    "[糗大了]": "😳",
    "[坏笑]": "😏",
    "[左哼哼]": "😤",
    "[右哼哼]": "😤",
    "[哈欠]": "🥱",
    "[鄙视]": "😒",
    "[委屈]": "🥺",
    "[快哭了]": "😢",
    "[阴险]": "😏",
    "[亲亲]": "😘",
    "[吓]": "😨",
    "[可怜]": "🥺",
    "[菜刀]": "🔪",
    "[西瓜]": "🍉",
    "[啤酒]": "🍺",
    "[篮球]": "🏀",
    "[乒乓]": "🏓",
    "[咖啡]": "☕",
    "[饭]": "🍚",
    "[猪头]": "🐷",
    "[玫瑰]": "🌹",
    "[凋谢]": "🥀",
    "[嘴唇]": "👄",
    "[爱心]": "❤️",
    "[心碎]": "💔",
    "[蛋糕]": "🎂",
    "[闪电]": "⚡",
    "[炸弹]": "💣",
    "[刀]": "🔪",
    "[足球]": "⚽",
    "[瓢虫]": "🐞",
    "[便便]": "💩",
    "[月亮]": "🌙",
    "[太阳]": "☀️",
    "[礼物]": "🎁",
    "[拥抱]": "🤗",
    "[强]": "👍",
    "[弱]": "👎",
    "[握手]": "🤝",
    "[胜利]": "✌️",
    "[抱拳]": "🙏",
    "[勾引]": "👉",
    "[拳头]": "👊",
    "[差劲]": "👎",
    "[爱你]": "😘",
    "[NO]": "🙅",
    "[OK]": "👌",
    "[爱情]": "💑",
    "[飞吻]": "😘",
    "[跳跳]": "😆",
    "[发抖]": "🥶",
    "[怄火]": "😠",
    "[转圈]": "😵‍💫",
    "[磕头]": "🙇",
    "[回头]": "👀",
    "[跳绳]": "🤸",
    "[投降]": "🙋",
    "[嘿哈]": "😆",
    "[捂脸]": "🤦",
    "[奸笑]": "😏",
    "[机智]": "🤔",
    "[皱眉]": "😟",
    "[耶]": "✌️",
    "[红包]": "🧧",
    "[鸡]": "🐔",
    "[笑脸]": "😊",
    "[生病]": "🤒",
    "[破涕为笑]": "😂",
    "[吐舌]": "😝",
    "[脸红]": "😳",
    "[恐惧]": "😱",
    "[失望]": "😞",
    "[无语]": "😑",
    "[鬼魂]": "👻",
    "[合十]": "🙏",
    "[强壮]": "💪",
    "[庆祝]": "🎉",
    "[吃瓜]": "🍉",
    "[加油]": "💪",
    "[汗]": "😓",
    "[天啊]": "😱",
    "[Emm]": "🤔",
    "[社会社会]": "😏",
    "[旺柴]": "🐶",
    "[好的]": "👌",
    "[打脸]": "🤦",
    "[哇]": "😲",
    "[翻白眼]": "🙄",
    "[666]": "🤙",
    "[让我看看]": "👀",
    "[叹气]": "😮‍💨",
    "[苦涩]": "😖",
    "[裂开]": "💔",
    "[赞]": "👍",
    "[踩]": "👎",
    "[可爱]": "😊",
    "[示爱]": "😘",
    "[酷]": "😎",
}

MAX_WECHAT_SHORTCODE_LENGTH = max(len(code) - 2 for code in WECHAT_EMOJI_CODES)
_SHORTCODE_RE = re.compile(
    rf"\[[^\[\]\s]{{1,{MAX_WECHAT_SHORTCODE_LENGTH}}}\]"
)
_FENCE_OPEN_RE = re.compile(r"^( {0,3})(`{3,}|~{3,})(.*)$")


def _is_escaped(text: str, index: int) -> bool:
    backslashes = 0
    index -= 1
    while index >= 0 and text[index] == "\\":
        backslashes += 1
        index -= 1
    return backslashes % 2 == 1


def _fence_opening(line: str) -> Optional[Tuple[str, int]]:
    match = _FENCE_OPEN_RE.match(line)
    if match is None:
        return None
    marker = match.group(2)
    info = match.group(3)
    if marker[0] == "`" and "`" in info:
        return None
    return marker[0], len(marker)


def _closing_fence(line: str, marker: str, minimum: int) -> bool:
    index = 0
    while index < len(line) and index < 4 and line[index] == " ":
        index += 1
    if index > 3:
        return False
    count = 0
    while index + count < len(line) and line[index + count] == marker:
        count += 1
    return count >= minimum and not line[index + count :].strip()


def _closing_backticks(line: str, start: int, count: int) -> int:
    token = "`" * count
    search = start
    while search < len(line):
        found = line.find(token, search)
        if found < 0:
            return -1
        before_ok = found == 0 or line[found - 1] != "`"
        after = found + count
        after_ok = after == len(line) or line[after] != "`"
        if before_ok and after_ok:
            return found
        search = found + 1
    return -1


def _markdown_code_mask(text: str) -> Tuple[bytearray, Optional[int]]:
    """Mark code spans/fences and return the earliest unclosed code start."""
    protected = bytearray(len(text))
    unclosed: Optional[int] = None
    offset = 0
    fence_marker: Optional[str] = None
    fence_length = 0
    fence_start = 0

    for raw_line in text.splitlines(keepends=True):
        body = raw_line.rstrip("\r\n")
        if fence_marker is not None:
            for index in range(offset, offset + len(raw_line)):
                protected[index] = 1
            if _closing_fence(body, fence_marker, fence_length):
                fence_marker = None
            offset += len(raw_line)
            continue

        opening = _fence_opening(body)
        if opening is not None:
            fence_marker, fence_length = opening
            fence_start = offset
            for index in range(offset, offset + len(raw_line)):
                protected[index] = 1
            offset += len(raw_line)
            continue

        index = 0
        while index < len(body):
            if body[index] != "`":
                index += 1
                continue
            end = index
            while end < len(body) and body[end] == "`":
                end += 1
            close = _closing_backticks(body, end, end - index)
            if close < 0:
                if unclosed is None:
                    unclosed = offset + index
                index = end
                continue
            code_end = close + (end - index)
            for position in range(offset + index, offset + code_end):
                protected[position] = 1
            index = code_end
        offset += len(raw_line)

    if fence_marker is not None and (unclosed is None or fence_start < unclosed):
        unclosed = fence_start
    return protected, unclosed


def wechat_codes_to_unicode(text: str) -> str:
    """Convert complete known WeChat shortcodes outside Markdown code."""
    if not text:
        return text
    protected, _ = _markdown_code_mask(text)
    output: List[str] = []
    index = 0
    while index < len(text):
        if (
            not protected[index]
            and text[index] == "["
            and not _is_escaped(text, index)
        ):
            match = _SHORTCODE_RE.match(text, index)
            if match is not None and not any(
                protected[position]
                for position in range(index, match.end())
            ):
                converted = WECHAT_EMOJI_CODES.get(match.group(0))
                if converted is not None:
                    output.append(converted)
                    index = match.end()
                    continue
        output.append(text[index])
        index += 1
    return "".join(output)


def wechat_stream_safe_prefix_length(text: str) -> int:
    """Return a prefix safe to emit without splitting code or a shortcode."""
    if not text:
        return 0
    protected, unclosed_code = _markdown_code_mask(text)
    limit = unclosed_code if unclosed_code is not None else len(text)

    last_open: Optional[int] = None
    for index in range(limit):
        character = text[index]
        if (
            not protected[index]
            and character == "["
            and not _is_escaped(text, index)
        ):
            last_open = index
    if last_open is not None:
        suffix = text[last_open + 1 : limit]
        if (
            "]" not in suffix
            and "[" not in suffix
            and not any(character.isspace() for character in suffix)
            and len(suffix) <= MAX_WECHAT_SHORTCODE_LENGTH
        ):
            return last_open
    trailing_backslashes = 0
    index = limit - 1
    while index >= 0 and text[index] == "\\":
        trailing_backslashes += 1
        index -= 1
    if trailing_backslashes % 2 == 1:
        return limit - 1
    return limit


def adjust_wechat_stream_cut(text: str, cut: int) -> int:
    """Move a proposed cut left so code spans and shortcodes stay intact."""
    if cut <= 0:
        return 0
    cut = min(cut, len(text))
    protected, _ = _markdown_code_mask(text)
    sensitive = bytearray(protected)
    for match in _SHORTCODE_RE.finditer(text):
        stripped = match.group(0)[1:-1]
        if (
            stripped
            and not any(character.isspace() for character in stripped)
        ):
            start = match.start()
            while start > 0 and text[start - 1] == "\\":
                start -= 1
            for position in range(start, match.end()):
                sensitive[position] = 1

    if cut < len(sensitive) and sensitive[cut]:
        while cut > 0 and sensitive[cut - 1]:
            cut -= 1
    return cut
