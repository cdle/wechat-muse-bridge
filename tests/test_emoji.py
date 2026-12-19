from __future__ import annotations

from pathlib import Path
from typing import Any, Mapping

import pytest

from wechat_muse_bridge.emoji import (
    WECHAT_EMOJI_CODES,
    adjust_wechat_stream_cut,
    wechat_codes_to_unicode,
    wechat_stream_safe_prefix_length,
)
from wechat_muse_bridge.media import (
    DisabledTranscriber,
    MessageConverter,
)


class NoopIlink:
    async def download_item(self, *args: Any, **kwargs: Any) -> Any:
        raise AssertionError("text conversion must not download media")


def test_mapping_covers_screenshot_and_common_codes() -> None:
    assert len(WECHAT_EMOJI_CODES) >= 100
    assert WECHAT_EMOJI_CODES["[强]"] == "👍"
    assert WECHAT_EMOJI_CODES["[发呆]"] == "😳"
    assert WECHAT_EMOJI_CODES["[害羞]"] == "☺️"
    assert WECHAT_EMOJI_CODES["[微笑]"] == "🙂"
    assert WECHAT_EMOJI_CODES["[旺柴]"] == "🐶"
    assert WECHAT_EMOJI_CODES["[让我看看]"] == "👀"
    assert all(
        code.startswith("[")
        and code.endswith("]")
        and converted != code
        for code, converted in WECHAT_EMOJI_CODES.items()
    )
    for ordinary in (
        "[文件]",
        "[视频]",
        "[语音]",
        "[图片]",
        "[引用]",
    ):
        assert ordinary not in WECHAT_EMOJI_CODES


def test_known_codes_convert_while_unknown_and_ordinary_brackets_remain() -> None:
    source = (
        "你好[强][发呆][害羞][微笑][不存在] "
        "[文件] jph.js [强强] [] [强 ]"
    )
    assert wechat_codes_to_unicode(source) == (
        "你好👍😳☺️🙂[不存在] "
        "[文件] jph.js [强强] [] [强 ]"
    )
    assert wechat_codes_to_unicode(r"\[强] 与 [强]") == r"\[强] 与 👍"


def test_markdown_code_spans_and_fences_are_not_converted() -> None:
    source = (
        "正文[强] `行内[发呆]代码` ``含`[害羞]``\n"
        "```python\n"
        "value = '[微笑]'\n"
        "```\n"
        "~~~text\n"
        "[旺柴]\n"
        "~~~\n"
        "结尾[耶]"
    )
    assert wechat_codes_to_unicode(source) == (
        "正文👍 `行内[发呆]代码` ``含`[害羞]``\n"
        "```python\n"
        "value = '[微笑]'\n"
        "```\n"
        "~~~text\n"
        "[旺柴]\n"
        "~~~\n"
        "结尾✌️"
    )


def test_stream_safe_prefix_holds_partial_shortcodes_and_open_code() -> None:
    assert wechat_stream_safe_prefix_length("前缀[强") == 2
    assert wechat_stream_safe_prefix_length("前缀[强]") == 5
    assert wechat_stream_safe_prefix_length("前缀[不存在") == 2
    assert wechat_stream_safe_prefix_length("前缀 [普通 空格") == len(
        "前缀 [普通 空格"
    )
    assert wechat_stream_safe_prefix_length("前缀 `[强") == 3
    assert wechat_stream_safe_prefix_length("前缀 `[强]` [微") == 9
    assert wechat_stream_safe_prefix_length("前缀[强`code") == 2
    assert wechat_stream_safe_prefix_length("```\n[强]\n") == 0
    assert wechat_stream_safe_prefix_length("```\n[强]\n```\n[微") == 12
    assert adjust_wechat_stream_cut("a" * 63 + "[强]" + "b" * 20, 64) == 63
    assert adjust_wechat_stream_cut("a" * 60 + "`[强]`" + "b" * 20, 62) == 60
    assert adjust_wechat_stream_cut("a" * 63 + r"\[强]", 64) == 63
    fence = "a" * 50 + "\n```\n" + "x" * 100 + "\n```\n"
    assert adjust_wechat_stream_cut(fence, 70) == 51
    assert wechat_stream_safe_prefix_length("前缀\\") == 2


@pytest.mark.asyncio
async def test_inbound_text_and_quote_convert_known_codes_only(
    tmp_path: Path,
) -> None:
    converter = MessageConverter(
        ilink=NoopIlink(),  # type: ignore[arg-type]
        files_dir=tmp_path / "files",
        media_dir=tmp_path / "media",
        max_inbound_file_bytes=1024,
        max_download_bytes=1024,
        max_extracted_text_chars=100,
        transcriber=DisabledTranscriber(),
    )
    message: Mapping[str, Any] = {
        "message_id": "inbound-emoji",
        "item_list": [
            {
                "type": 1,
                "text_item": {"text": "收到[强] `[发呆]` [未知]"},
                "ref_msg": {
                    "title": "[害羞]",
                    "message_item": {
                        "type": 1,
                        "text_item": {"text": "[微笑] 原文"},
                    },
                },
            }
        ],
    }
    converted = await converter.convert(
        message,
        session_id="session",
        device_id="gadget-abcdef",
        quote_lookup=lambda _: None,
    )
    assert converted.text == (
        "[引用]\n☺️\n🙂 原文\n\n"
        "收到👍 `[发呆]` [未知]"
    )
    assert "[强]" not in converted.text
    assert "[微笑]" not in converted.text
    assert "[害羞]" not in converted.text
    assert converted.images == ()
