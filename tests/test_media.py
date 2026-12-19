from __future__ import annotations

import io
import os
from pathlib import Path
from typing import Any, List, Mapping, Optional

import pytest
from PIL import Image

from wechat_muse_bridge.ilink_client import DownloadedMedia
from wechat_muse_bridge.media import (
    DisabledTranscriber,
    MessageConverter,
    SilkDecoder,
    Transcriber,
    compress_image_for_muse,
    extract_file_text_sync,
    fit_images_to_request,
    format_human_size,
    format_video_duration,
    pcm16le_to_wav,
)
from wechat_muse_bridge.muse_client import MAX_IMAGE_BYTES, build_chat_body
from wechat_muse_bridge.text import FilePolicy


def noisy_png(width: int, height: int) -> bytes:
    image = Image.frombytes("RGB", (width, height), os.urandom(width * height * 3))
    output = io.BytesIO()
    image.save(output, format="PNG", compress_level=1)
    return output.getvalue()


def test_human_size_and_duration_formatting() -> None:
    assert format_human_size(40924) == "40 KB"
    assert format_human_size(1572864) == "1.5 MB"
    assert format_human_size(512) == "<1 KB"
    assert "bytes" not in format_human_size(40924).lower()
    assert format_video_duration(5.2) == "0:05"
    assert format_video_duration(65) == "1:05"
    assert format_video_duration(3605) == "1:00:05"
    assert format_video_duration(0.4) == "0:01"
    assert format_video_duration(None) is None
    assert format_video_duration(float("nan")) is None


def test_large_image_is_compressed_below_two_mib() -> None:
    original = noisy_png(1400, 1400)
    assert len(original) > MAX_IMAGE_BYTES
    image = compress_image_for_muse(original, "photo.png")
    assert image.mime_type == "image/jpeg"
    assert image.filename == "photo.jpg"
    assert len(image.data) <= MAX_IMAGE_BYTES
    with Image.open(io.BytesIO(image.data)) as decoded:
        assert decoded.format == "JPEG"
        assert max(decoded.size) <= 1600


def test_multiple_images_fit_the_four_mib_request_limit() -> None:
    originals = [(noisy_png(900, 900), f"image-{index}.png") for index in range(3)]
    text = "describe these"
    images = fit_images_to_request(
        originals,
        text=text,
        session_id="session",
        device_id="gadget-abcdef",
    )
    assert len(images) == 3
    body = build_chat_body(
        text=text,
        images=images,
        session_id="session",
        device_id="gadget-abcdef",
    )
    assert len(body["items"]) == 4


def test_text_file_extraction_and_truncation(tmp_path: Path) -> None:
    path = tmp_path / "notes.md"
    path.write_text("你好\nMuse", encoding="utf-8")
    extracted = extract_file_text_sync(path, 100)
    assert extracted is not None
    assert extracted.text == "你好\nMuse"
    assert extracted.truncated is False
    truncated = extract_file_text_sync(path, 2)
    assert truncated is not None and truncated.text == "你好"
    assert truncated.truncated is True


def write_simple_pdf(path: Path, text: str) -> None:
    objects = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
        b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 400 200] /Contents 4 0 R /Resources << /Font << /F1 5 0 R >> >> >>",
        (
            f"<< /Length {len(text) + 33} >>\nstream\n"
            f"BT /F1 12 Tf 20 100 Td ({text}) Tj ET\nendstream"
        ).encode("ascii"),
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
    ]
    output = bytearray(b"%PDF-1.4\n")
    offsets = [0]
    for index, body in enumerate(objects, start=1):
        offsets.append(len(output))
        output.extend(f"{index} 0 obj\n".encode("ascii"))
        output.extend(body)
        output.extend(b"\nendobj\n")
    xref_at = len(output)
    output.extend(f"xref\n0 {len(objects) + 1}\n".encode("ascii"))
    output.extend(b"0000000000 65535 f \n")
    for offset in offsets[1:]:
        output.extend(f"{offset:010d} 00000 n \n".encode("ascii"))
    output.extend(
        (
            f"trailer\n<< /Size {len(objects) + 1} /Root 1 0 R >>\n"
            f"startxref\n{xref_at}\n%%EOF\n"
        ).encode("ascii")
    )
    path.write_bytes(output)


def test_pdf_office_and_odt_text_extraction(tmp_path: Path) -> None:
    pdf_path = tmp_path / "sample.pdf"
    write_simple_pdf(pdf_path, "Hello PDF")
    pdf_text = extract_file_text_sync(pdf_path, 1000)
    assert pdf_text is not None and "Hello PDF" in pdf_text.text

    from docx import Document

    docx_path = tmp_path / "sample.docx"
    document = Document()
    document.add_paragraph("Hello DOCX")
    document.save(docx_path)
    docx_text = extract_file_text_sync(docx_path, 1000)
    assert docx_text is not None and "Hello DOCX" in docx_text.text

    from openpyxl import Workbook

    xlsx_path = tmp_path / "sample.xlsx"
    workbook = Workbook()
    workbook.active["A1"] = "Hello XLSX"
    workbook.save(xlsx_path)
    xlsx_text = extract_file_text_sync(xlsx_path, 1000)
    assert xlsx_text is not None and "Hello XLSX" in xlsx_text.text

    from pptx import Presentation
    from pptx.util import Inches

    pptx_path = tmp_path / "sample.pptx"
    presentation = Presentation()
    slide = presentation.slides.add_slide(presentation.slide_layouts[6])
    textbox = slide.shapes.add_textbox(Inches(1), Inches(1), Inches(4), Inches(1))
    textbox.text_frame.text = "Hello PPTX"
    presentation.save(pptx_path)
    pptx_text = extract_file_text_sync(pptx_path, 1000)
    assert pptx_text is not None and "Hello PPTX" in pptx_text.text

    import zipfile

    odt_path = tmp_path / "sample.odt"
    with zipfile.ZipFile(odt_path, "w") as archive:
        archive.writestr(
            "content.xml",
            (
                '<office:document xmlns:office="urn:oasis:names:tc:opendocument:xmlns:office:1.0" '
                'xmlns:text="urn:oasis:names:tc:opendocument:xmlns:text:1.0">'
                "<text:p>Hello ODT</text:p></office:document>"
            ),
        )
    odt_text = extract_file_text_sync(odt_path, 1000)
    assert odt_text is not None and "Hello ODT" in odt_text.text


class FakeTranscriber(Transcriber):
    enabled = True

    def __init__(self, result: Optional[str]) -> None:
        self.result = result
        self.calls = 0

    async def transcribe(
        self,
        wav: bytes,
        *,
        language: Optional[str] = None,
    ) -> Optional[str]:
        self.calls += 1
        assert wav.startswith(b"RIFF")
        return self.result


class FakeSilkDecoder(SilkDecoder):
    async def decode(self, silk: bytes) -> Optional[bytes]:
        return pcm16le_to_wav(b"\x00\x00" * 100, 24000)


class FakeIlink:
    def __init__(self, downloads: Mapping[str, DownloadedMedia]) -> None:
        self.downloads = downloads
        self.calls: List[int] = []

    async def download_item(
        self,
        item: Mapping[str, Any],
        *,
        destination_dir: Path,
        max_bytes: int,
    ) -> DownloadedMedia:
        item_type = int(item["type"])
        self.calls.append(item_type)
        if item_type not in self.downloads:
            raise RuntimeError("fixture download missing")
        return self.downloads[item_type]


class FakeFfmpeg:
    def __init__(
        self,
        frame: Path,
        audio: Optional[Path],
        *,
        duration: Optional[float] = None,
        frame_count: int = 1,
    ) -> None:
        self.frame = frame
        self.audio = audio
        self.duration = duration
        self.frame_count = frame_count
        self.duration_calls = 0
        self.frame_calls = 0
        self.audio_calls = 0
        self.container_extension: Optional[str] = None

    async def probe_duration(self, video_path: Path) -> Optional[float]:
        self.duration_calls += 1
        return self.duration

    async def probe_container_extension(self, video_path: Path) -> Optional[str]:
        return self.container_extension

    async def extract_frames(self, video_path: Path, output_dir: Path, *, max_frames: int = 3) -> List[Path]:
        self.frame_calls += 1
        targets: List[Path] = []
        for index in range(min(self.frame_count, max_frames)):
            target = output_dir / f"frame-{index}.jpg"
            target.write_bytes(self.frame.read_bytes())
            targets.append(target)
        return targets

    async def extract_audio_wav(self, video_path: Path, output_path: Path) -> bool:
        self.audio_calls += 1
        if self.audio is None:
            return False
        output_path.write_bytes(self.audio.read_bytes())
        return True


@pytest.mark.asyncio
async def test_converter_voice_file_video_and_quote(tmp_path: Path) -> None:
    files_dir = tmp_path / "files"
    media_dir = tmp_path / "media"
    files_dir.mkdir()
    (media_dir / "inbound").mkdir(parents=True)
    text_file = files_dir / "report.txt"
    text_file.write_text("file-text-should-not-be-pasted", encoding="utf-8")
    silk_file = files_dir / "voice.silk"
    silk_file.write_bytes(b"#!SILK_V3 fixture")
    video_file = files_dir / "clip.mp4"
    video_file.write_bytes(b"video")
    frame_file = tmp_path / "frame.jpg"
    frame_file.write_bytes(noisy_png(64, 64))
    downloads = {
        3: DownloadedMedia(silk_file, "voice", "voice.silk", silk_file.stat().st_size, "audio/silk"),
        4: DownloadedMedia(text_file, "file", "report.txt", text_file.stat().st_size, "text/plain"),
        5: DownloadedMedia(video_file, "video", "clip.mp4", video_file.stat().st_size, "video/mp4"),
    }
    transcriber = FakeTranscriber("local transcript should not appear")
    converter = MessageConverter(
        ilink=FakeIlink(downloads),  # type: ignore[arg-type]
        files_dir=files_dir,
        media_dir=media_dir,
        max_inbound_file_bytes=10000,
        max_download_bytes=10000,
        max_extracted_text_chars=1000,
        transcriber=transcriber,
        ffmpeg=FakeFfmpeg(frame_file, None),  # type: ignore[arg-type]
        silk_decoder=FakeSilkDecoder(),
    )
    message = {
        "message_id": "m1",
        "item_list": [
            {
                "type": 1,
                "text_item": {"text": "请看"},
                "ref_msg": {
                    "title": "原消息",
                    "message_item": {"type": 1, "text_item": {"text": "被引用"}},
                },
            },
            {"type": 3, "voice_item": {"media": {}}},
            {"type": 4, "file_item": {"file_name": "report.txt", "media": {}}},
            {"type": 5, "video_item": {"media": {}}},
            {"type": 2, "image_item": {"media": {}}},
        ],
    }
    # Keep the image downloader deterministic inside the same fixture.
    downloads[2] = DownloadedMedia(frame_file, "image", "frame.jpg", frame_file.stat().st_size, "image/jpeg")
    converted = await converter.convert(
        message,
        session_id="session",
        device_id="gadget-abcdef",
        quote_lookup=lambda _: None,
    )
    expected = "\n\n".join(
        [
            "[引用]\n原消息\n被引用",
            "请看",
            "[语音]",
            "[文件] report.txt（<1 KB）",
            "[视频]",
        ]
    )
    assert converted.text == expected
    assert "file-text-should-not-be-pasted" not in converted.text
    assert "local transcript should not appear" not in converted.text
    assert "wmb-" not in converted.text
    assert "[[" not in converted.text
    assert "容器" not in converted.text
    assert str(files_dir) not in converted.text
    assert "bytes" not in converted.text.lower()
    assert "摘录" not in converted.text
    assert len(converted.images) == 1
    assert transcriber.calls == 0
    assert (files_dir / "voice.silk").exists()
    assert (files_dir / "voice.wav").exists()
    assert (files_dir / "report.txt").exists()
    stored_videos = list(files_dir.glob("video-*.mp4"))
    assert len(stored_videos) == 1
    assert stored_videos[0].read_bytes() == b"video"
    assert not (files_dir / "clip.mp4").exists()


@pytest.mark.asyncio
async def test_voice_prefers_wechat_server_transcript(tmp_path: Path) -> None:
    converter = MessageConverter(
        ilink=FakeIlink({}),  # type: ignore[arg-type]
        files_dir=tmp_path / "files",
        media_dir=tmp_path / "media",
        max_inbound_file_bytes=1000,
        max_download_bytes=1000,
        max_extracted_text_chars=100,
        transcriber=DisabledTranscriber(),
    )
    message = {
        "message_id": "m2",
        "item_list": [
            {"type": 3, "voice_item": {"text": "微信转写", "media": {}}}
        ],
    }
    converted = await converter.convert(
        message,
        session_id="session",
        device_id="gadget-abcdef",
        quote_lookup=lambda _: None,
    )
    assert converted.text == "[语音] 微信转写"
    assert converted.images == ()


@pytest.mark.asyncio
async def test_video_is_text_only_and_preserves_container_extension(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    files_dir = tmp_path / "files"
    media_dir = tmp_path / "media"
    files_dir.mkdir()
    stamps = iter(
        [
            "20261218-213045",
            "20261218-213046",
            "20261218-213047",
            "20261218-213045",
        ]
    )
    monkeypatch.setattr(
        "wechat_muse_bridge.media._video_timestamp",
        lambda: next(stamps),
    )
    transcriber = FakeTranscriber("local transcript should not appear")
    ffmpeg_instances: List[FakeFfmpeg] = []

    def make_download(tag: str, payload: bytes) -> DownloadedMedia:
        source = files_dir / f"incoming-{tag}-video.bin"
        source.write_bytes(payload)
        return DownloadedMedia(
            source,
            "video",
            "video.bin",
            source.stat().st_size,
            "video/mp4",
        )

    def make_converter(
        download: DownloadedMedia,
        *,
        duration: Optional[float],
    ) -> MessageConverter:
        ffmpeg = FakeFfmpeg(
            tmp_path / "unused-frame.jpg",
            None,
            duration=duration,
        )
        ffmpeg_instances.append(ffmpeg)
        return MessageConverter(
            ilink=FakeIlink({5: download}),  # type: ignore[arg-type]
            files_dir=files_dir,
            media_dir=media_dir,
            max_inbound_file_bytes=100000,
            max_download_bytes=100000,
            max_extracted_text_chars=500,
            transcriber=transcriber,
            ffmpeg=ffmpeg,  # type: ignore[arg-type]
        )

    message = {"message_id": "v1", "item_list": [{"type": 5, "video_item": {"media": {}}}]}
    mp4_payload = b"\x00\x00\x00\x18ftypmp42" + b"\x00" * 4 + b"mp4-video-payload"
    converted = await make_converter(
        make_download("mp4", mp4_payload),
        duration=2.4,
    ).convert(
        message,
        session_id="session",
        device_id="gadget-abcdef",
        quote_lookup=lambda _: None,
    )
    assert converted.text == "[视频 0:02]"
    assert converted.images == ()
    assert "wmb-" not in converted.text
    assert "[[" not in converted.text
    assert "已附" not in converted.text
    assert "关键帧" not in converted.text
    assert "旁白" not in converted.text
    assert "容器" not in converted.text
    assert str(files_dir) not in converted.text
    assert "bytes" not in converted.text.lower()
    assert (files_dir / "video-20261218-213045.mp4").read_bytes() == mp4_payload

    webm_payload = b"\x1a\x45\xdf\xa3" + b"\x00" * 8 + b"webm-video-payload"
    without_duration = await make_converter(
        make_download("webm", webm_payload),
        duration=None,
    ).convert(
        message,
        session_id="session",
        device_id="gadget-abcdef",
        quote_lookup=lambda _: None,
    )
    assert without_duration.text == "[视频]"
    assert without_duration.images == ()
    assert "[[" not in without_duration.text
    assert "0:" not in without_duration.text
    assert (files_dir / "video-20261218-213046.webm").read_bytes() == webm_payload

    mov_payload = b"\x00\x00\x00\x14ftypqt  " + b"quicktime-video-payload"
    mov_result = await make_converter(
        make_download("mov", mov_payload),
        duration=65.0,
    ).convert(
        message,
        session_id="session",
        device_id="gadget-abcdef",
        quote_lookup=lambda _: None,
    )
    assert mov_result.text == "[视频 1:05]"
    assert mov_result.images == ()
    assert (files_dir / "video-20261218-213047.mov").read_bytes() == mov_payload

    duplicate_payload = b"\x00\x00\x00\x18ftypisom" + b"\x00" * 4 + b"second-mp4"
    duplicate = await make_converter(
        make_download("duplicate", duplicate_payload),
        duration=None,
    ).convert(
        message,
        session_id="session",
        device_id="gadget-abcdef",
        quote_lookup=lambda _: None,
    )
    assert duplicate.text == "[视频]"
    assert duplicate.images == ()
    assert (
        files_dir / "video-20261218-213045-2.mp4"
    ).read_bytes() == duplicate_payload
    assert (files_dir / "video-20261218-213045.mp4").read_bytes() == mp4_payload

    assert sorted(path.name for path in files_dir.iterdir()) == [
        "video-20261218-213045-2.mp4",
        "video-20261218-213045.mp4",
        "video-20261218-213046.webm",
        "video-20261218-213047.mov",
    ]
    assert not list(media_dir.rglob("*.jpg"))
    assert sum(ffmpeg.frame_calls for ffmpeg in ffmpeg_instances) == 0
    assert sum(ffmpeg.audio_calls for ffmpeg in ffmpeg_instances) == 0
    assert sum(ffmpeg.duration_calls for ffmpeg in ffmpeg_instances) == 4
    assert transcriber.calls == 0


@pytest.mark.asyncio
async def test_inbound_file_preserves_name_and_does_not_overwrite(
    tmp_path: Path,
) -> None:
    files_dir = tmp_path / "files"
    media_dir = tmp_path / "media"
    files_dir.mkdir()
    (media_dir / "inbound").mkdir(parents=True)
    downloaded_path = files_dir / "incoming-dbff8f9bd9-jph.js"
    body = ("不应出现在消息里的正文\n" + "长文本" * 300).encode("utf-8")
    downloaded_path.write_bytes(body + b" " * (40924 - len(body)))
    downloads = {
        4: DownloadedMedia(
            downloaded_path,
            "file",
            "jph.js",
            downloaded_path.stat().st_size,
            "text/javascript",
        )
    }
    converter = MessageConverter(
        ilink=FakeIlink(downloads),  # type: ignore[arg-type]
        files_dir=files_dir,
        media_dir=media_dir,
        max_inbound_file_bytes=100000,
        max_download_bytes=100000,
        max_extracted_text_chars=20000,
        transcriber=DisabledTranscriber(),
    )
    message = {
        "message_id": "f1",
        "item_list": [
            {
                "type": 4,
                "file_item": {"file_name": "jph.js", "len": "40924", "media": {}},
            }
        ],
    }
    converted = await converter.convert(
        message,
        session_id="session",
        device_id="gadget-abcdef",
        quote_lookup=lambda _: None,
    )
    assert converted.text == "[文件] jph.js（40 KB）"
    assert (files_dir / "jph.js").read_bytes().startswith(body)
    assert not downloaded_path.exists()
    assert "不应出现在消息里的正文" not in converted.text
    assert "长文本" not in converted.text
    assert "内容摘录" not in converted.text
    assert "摘录" not in converted.text
    assert "容器" not in converted.text
    assert str(files_dir) not in converted.text
    assert "bytes" not in converted.text.lower()
    assert "40924" not in converted.text
    assert "[[" not in converted.text
    assert "wmb-" not in converted.text
    assert FilePolicy([files_dir]).resolve("jph.js").read_bytes().startswith(body)

    second_source = files_dir / "incoming-again-jph.js"
    second_payload = b"second file must not replace the first\n" * 60
    second_source.write_bytes(second_payload)
    second_converter = MessageConverter(
        ilink=FakeIlink(
            {
                4: DownloadedMedia(
                    second_source,
                    "file",
                    "jph.js",
                    len(second_payload),
                    "text/javascript",
                )
            }
        ),  # type: ignore[arg-type]
        files_dir=files_dir,
        media_dir=media_dir,
        max_inbound_file_bytes=100000,
        max_download_bytes=100000,
        max_extracted_text_chars=20000,
        transcriber=DisabledTranscriber(),
    )
    second = await second_converter.convert(
        message,
        session_id="session",
        device_id="gadget-abcdef",
        quote_lookup=lambda _: None,
    )
    assert second.text == "[文件] jph-2.js（2.3 KB）"
    assert (files_dir / "jph.js").read_bytes().startswith(body)
    assert (files_dir / "jph-2.js").read_bytes() == second_payload
    assert (files_dir / "jph-2.js").name in second.text
    assert str(files_dir) not in second.text
    assert "[[" not in second.text
    assert "bytes" not in second.text.lower()
    assert FilePolicy([files_dir]).resolve("jph-2.js").read_bytes() == second_payload


@pytest.mark.asyncio
async def test_binary_file_preserves_name_without_excerpt_or_marker(
    tmp_path: Path,
) -> None:
    files_dir = tmp_path / "files"
    media_dir = tmp_path / "media"
    files_dir.mkdir()
    (media_dir / "inbound").mkdir(parents=True)
    binary_path = files_dir / "incoming-a1b2c3d4e5-photo.bin"
    binary_path.write_bytes(b"\x00\x01\x02" * 1000)
    downloads = {
        4: DownloadedMedia(
            binary_path,
            "file",
            "photo.bin",
            binary_path.stat().st_size,
            "application/octet-stream",
        )
    }
    converter = MessageConverter(
        ilink=FakeIlink(downloads),  # type: ignore[arg-type]
        files_dir=files_dir,
        media_dir=media_dir,
        max_inbound_file_bytes=10000,
        max_download_bytes=10000,
        max_extracted_text_chars=500,
        transcriber=DisabledTranscriber(),
    )
    converted = await converter.convert(
        {
            "message_id": "b1",
            "item_list": [
                {"type": 4, "file_item": {"file_name": "photo.bin", "media": {}}}
            ],
        },
        session_id="session",
        device_id="gadget-abcdef",
        quote_lookup=lambda _: None,
    )
    assert converted.text == f"[文件] photo.bin（{format_human_size(3000)}）"
    assert (files_dir / "photo.bin").read_bytes() == b"\x00\x01\x02" * 1000
    assert "内容摘录" not in converted.text
    assert "摘录" not in converted.text
    assert str(files_dir) not in converted.text
    assert "[[" not in converted.text
    assert "wmb-" not in converted.text
    assert "bytes" not in converted.text.lower()


@pytest.mark.asyncio
async def test_voice_without_transcript_stores_audio_without_marker(
    tmp_path: Path,
) -> None:
    files_dir = tmp_path / "files"
    media_dir = tmp_path / "media"
    files_dir.mkdir()
    (media_dir / "inbound").mkdir(parents=True)
    silk_path = files_dir / "incoming-a1b2c3d4e5-voice.silk"
    silk_path.write_bytes(b"#!SILK_V3 fixture")
    downloads = {
        3: DownloadedMedia(
            silk_path,
            "voice",
            "voice.silk",
            silk_path.stat().st_size,
            "audio/silk",
        )
    }
    transcriber = FakeTranscriber("local transcript should not appear")
    converter = MessageConverter(
        ilink=FakeIlink(downloads),  # type: ignore[arg-type]
        files_dir=files_dir,
        media_dir=media_dir,
        max_inbound_file_bytes=10000,
        max_download_bytes=10000,
        max_extracted_text_chars=500,
        transcriber=transcriber,
        silk_decoder=FakeSilkDecoder(),
    )
    message = {"message_id": "a1", "item_list": [{"type": 3, "voice_item": {"media": {}}}]}
    converted = await converter.convert(
        message,
        session_id="session",
        device_id="gadget-abcdef",
        quote_lookup=lambda _: None,
    )
    assert converted.text == "[语音]"
    assert (files_dir / "voice.silk").read_bytes() == b"#!SILK_V3 fixture"
    assert (files_dir / "voice.wav").exists()
    assert "local transcript should not appear" not in converted.text
    assert str(files_dir) not in converted.text
    assert "WAV" not in converted.text
    assert "bytes" not in converted.text.lower()
    assert "[[" not in converted.text
    assert "wmb-" not in converted.text
    assert transcriber.calls == 0

    class NoSilkDecoder(SilkDecoder):
        async def decode(self, silk: bytes) -> Optional[bytes]:
            return None

    failed_files_dir = tmp_path / "failed-files"
    failed_files_dir.mkdir()
    failed_source = failed_files_dir / "incoming-voice.silk"
    failed_source.write_bytes(b"#!SILK_V3 undecodable")
    failed_converter = MessageConverter(
        ilink=FakeIlink(
            {
                3: DownloadedMedia(
                    failed_source,
                    "voice",
                    "voice.silk",
                    failed_source.stat().st_size,
                    "audio/silk",
                )
            }
        ),  # type: ignore[arg-type]
        files_dir=failed_files_dir,
        media_dir=media_dir,
        max_inbound_file_bytes=10000,
        max_download_bytes=10000,
        max_extracted_text_chars=500,
        transcriber=DisabledTranscriber(),
        silk_decoder=NoSilkDecoder(),
    )
    failed = await failed_converter.convert(
        message,
        session_id="session",
        device_id="gadget-abcdef",
        quote_lookup=lambda _: None,
    )
    assert failed.text == "[语音]"
    assert (failed_files_dir / "voice.silk").read_bytes() == b"#!SILK_V3 undecodable"
    assert not (failed_files_dir / "voice.wav").exists()
    assert str(failed_files_dir) not in failed.text
    assert "bytes" not in failed.text.lower()
    assert "[[" not in failed.text
    assert "wmb-" not in failed.text


@pytest.mark.asyncio
async def test_oversized_file_summary_is_human_readable(tmp_path: Path) -> None:
    files_dir = tmp_path / "files"
    media_dir = tmp_path / "media"
    files_dir.mkdir()
    (media_dir / "inbound").mkdir(parents=True)
    ilink = FakeIlink({})
    converter = MessageConverter(
        ilink=ilink,  # type: ignore[arg-type]
        files_dir=files_dir,
        media_dir=media_dir,
        max_inbound_file_bytes=1000,
        max_download_bytes=10000,
        max_extracted_text_chars=500,
        transcriber=DisabledTranscriber(),
    )
    converted = await converter.convert(
        {
            "message_id": "big",
            "item_list": [
                {
                    "type": 4,
                    "file_item": {
                        "file_name": "jph.js",
                        "len": "40924",
                        "media": {},
                    },
                }
            ],
        },
        session_id="session",
        device_id="gadget-abcdef",
        quote_lookup=lambda _: None,
    )
    assert converted.text == "[文件] jph.js（40 KB，未下载）"
    assert ilink.calls == []
    assert "bytes" not in converted.text.lower()
    assert "40924" not in converted.text
    assert "wmb-file" not in converted.text
    assert str(files_dir) not in converted.text
    assert "[[" not in converted.text

