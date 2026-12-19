from __future__ import annotations

from pathlib import Path

import pytest

from wechat_muse_bridge.text import (
    CIRCLED_NUMBERS,
    FileNotAllowed,
    FilePolicy,
    WidgetRegistry,
    extract_file_markers,
    message_summary,
    option_mark,
    parse_option_number,
    render_quote,
    resolve_choice,
    resolve_partial_quote,
    split_message,
    transcript_text,
)


def test_split_message_uses_grapheme_clusters() -> None:
    family = "👨‍👩‍👧‍👦"
    flag = "🇨🇳"
    combining = "e\u0301"
    text = family * 1000 + flag * 1000 + combining * 1000
    parts = split_message(text, 2000)
    assert len(parts) == 2
    assert "".join(parts) == text
    assert len(list(__import__("uniseg.graphemecluster", fromlist=["grapheme_clusters"]).grapheme_clusters(parts[0]))) == 2000
    assert parts[0].endswith(flag)
    assert parts[1].startswith(combining)


def test_option_numbers_cover_circled_and_arabic() -> None:
    assert len(CIRCLED_NUMBERS) == 50
    assert option_mark(1) == "①"
    assert option_mark(50) == "㊿"
    assert option_mark(51) == "51."
    assert parse_option_number("①") == 1
    assert parse_option_number(" 50 ") == 50
    assert parse_option_number("１２") == 12
    assert parse_option_number("51") == 51
    assert parse_option_number("① 正文") is None


def test_widget_render_and_choice_resolution() -> None:
    registry = WidgetRegistry()
    registry.observe(
        {
            "event": "message.assistant",
            "payload": {
                "widgets": [
                    {
                        "kind": "option",
                        "widget_id": "lunch",
                        "data": {"options": ["Pasta", "菜\n和 饭"]},
                    },
                    {"kind": "chart", "widget_id": "score", "data": {}},
                ]
            },
        }
    )
    rendered = registry.render(
        "选择：\n[[hatch_widget:lunch]]\n[[hatch_widget:score]]\n[[hatch_widget:missing]]"
    )
    assert "① Pasta" in rendered.text
    assert "② 菜 和 饭" in rendered.text
    assert "chart" in rendered.text
    assert rendered.options == ("Pasta", "菜\n和 饭")
    resolved = resolve_choice("2", rendered.options)
    assert resolved.text == "菜\n和 饭"
    assert resolved.consumed is True
    assert resolve_choice("3", rendered.options).error is not None
    assert resolve_choice("自由文本", rendered.options).text == "自由文本"
    assert resolve_choice("2", ()).text == "2"


def test_file_markers_are_stripped_and_policy_blocks_escape(tmp_path: Path) -> None:
    state_files = tmp_path / "files"
    extra = tmp_path / "extra"
    state_files.mkdir()
    extra.mkdir()
    good = state_files / "report.txt"
    good.write_text("hello", encoding="utf-8")
    outside = tmp_path / "secret.txt"
    outside.write_text("secret", encoding="utf-8")
    policy = FilePolicy([state_files, extra])
    extracted = extract_file_markers(f"结果如下\n[[wechat-file:{good}]]\n")
    assert extracted.remaining_text == "结果如下"
    assert extracted.paths == (str(good),)
    assert policy.resolve(str(good)) == good.resolve()
    assert policy.resolve("report.txt") == good.resolve()
    with pytest.raises(FileNotAllowed):
        policy.resolve(str(outside))
    link = extra / "link.txt"
    link.symlink_to(outside)
    with pytest.raises(FileNotAllowed):
        policy.resolve(str(link))


def test_quote_reconstruction_inline_cache_and_partial() -> None:
    inline = render_quote(
        {"title": "原问题", "message_item": {"type": 1, "text_item": {"text": "原文"}}},
        lambda _: None,
    )
    assert "原问题" in inline and "原文" in inline
    cache = {"m1": {"body": "甲乙丙丁甲乙丙丁"}}
    assert "甲乙丙丁甲乙丙丁" in render_quote({"svr_id": "m1"}, cache.get)
    partial = {
        "start": "甲",
        "end": "乙",
        "startindex": 1,
        "endindex": 1,
    }
    assert resolve_partial_quote(cache["m1"]["body"], partial) == "甲乙"
    missing = render_quote({"svr_id": "nope"}, cache.get)
    assert "原消息内容暂不可用" in missing
    assert "nope" not in missing
    assert "未缓存" not in missing


def test_message_summary_includes_text_and_media_labels() -> None:
    summary = message_summary(
        {
            "item_list": [
                {"type": 1, "text_item": {"text": "看看"}},
                {"type": 2, "image_item": {}},
                {"type": 4, "file_item": {"file_name": "report.pdf"}},
            ]
        }
    )
    assert summary == "看看\n[图片]\n[文件] report.pdf"
    unknown = message_summary({"item_list": [{"type": 99}]})
    assert unknown == "[其他消息]"
    assert "99" not in unknown


def test_transcript_text_only_returns_assistant_text() -> None:
    transcript = {
        "messages": [
            {"role": "user", "content": [{"type": "text", "text": "question"}]},
            {
                "id": "m1",
                "role": "assistant",
                "content": [{"type": "text", "text": "a"}, {"type": "image"}],
            },
            {
                "id": "m2",
                "role": "assistant",
                "content": [{"type": "text", "text": "b"}],
            },
        ]
    }
    assert transcript_text(transcript) == "b"
    assert transcript_text(transcript, "m1") == "a"
    assert transcript_text("plain") == "plain"

