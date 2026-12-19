"""Inbound media conversion and safe Muse image preparation."""

from __future__ import annotations

import asyncio
import contextlib
import errno
import io
import json
import logging
import math
import os
import shutil
import struct
import tempfile
import zipfile
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple
from xml.etree import ElementTree

from PIL import Image, ImageOps, UnidentifiedImageError

from .emoji import wechat_codes_to_unicode
from .ilink_client import DownloadedMedia, IlinkClient, sanitize_filename
from .muse_client import (
    MAX_IMAGE_BYTES,
    MAX_REQUEST_BYTES,
    MuseImage,
    MuseValidationError,
    build_chat_body,
)
from .storage import atomic_write_bytes, ensure_private_dir
from .text import render_quote

log = logging.getLogger(__name__)

MAX_INBOUND_IMAGES = 8
TEXT_EXTENSIONS = frozenset(
    {
        ".txt",
        ".md",
        ".csv",
        ".json",
        ".log",
        ".yaml",
        ".yml",
        ".toml",
        ".ini",
        ".cfg",
        ".xml",
        ".html",
        ".htm",
        ".py",
        ".js",
        ".ts",
        ".tsx",
        ".sql",
        ".sh",
    }
)
IMAGE_SUFFIX_BY_MIME = {
    "image/jpeg": ".jpg",
    "image/png": ".png",
    "image/gif": ".gif",
    "image/webp": ".webp",
}
VIDEO_SUFFIX_BY_MIME = {
    "video/mp4": ".mp4",
    "video/quicktime": ".mov",
    "video/webm": ".webm",
    "video/x-matroska": ".mkv",
    "video/x-msvideo": ".avi",
    "video/x-flv": ".flv",
    "video/mp2t": ".ts",
    "video/mpeg": ".mpg",
    "video/3gpp": ".3gp",
    "video/3gpp2": ".3g2",
    "video/x-m4v": ".m4v",
    "video/x-ms-wmv": ".wmv",
    "video/ogg": ".ogv",
}
VIDEO_CONTAINER_SUFFIXES = frozenset(VIDEO_SUFFIX_BY_MIME.values()) | {".m2ts"}
FFPROBE_SUFFIX_BY_FORMAT = {
    "webm": ".webm",
    "matroska": ".mkv",
    "avi": ".avi",
    "flv": ".flv",
    "mpegts": ".ts",
    "mpeg": ".mpg",
    "ogg": ".ogv",
    "asf": ".wmv",
    "wmv": ".wmv",
    "mov": ".mp4",
    "mp4": ".mp4",
    "m4v": ".m4v",
    "3gp": ".3gp",
    "3g2": ".3g2",
}
ASF_HEADER = b"\x30\x26\xb2\x75\x8e\x66\xcf\x11\xa6\xd9\x00\xaa\x00\x62\xce\x6c"


class MediaConversionError(RuntimeError):
    pass


def format_human_size(size: int) -> str:
    """Format a byte count for chat without raw byte counts."""
    if size <= 0:
        return "0 KB"
    if size < 1024:
        return "<1 KB"
    for unit, divisor in (("GB", 1024**3), ("MB", 1024**2), ("KB", 1024)):
        if size >= divisor:
            value = f"{size / divisor:.1f}".rstrip("0").rstrip(".")
            return f"{value} {unit}"
    return "<1 KB"


def format_video_duration(seconds: Optional[float]) -> Optional[str]:
    if seconds is None or not math.isfinite(seconds) or seconds <= 0:
        return None
    total = max(1, int(round(seconds)))
    hours, remainder = divmod(total, 3600)
    minutes, secs = divmod(remainder, 60)
    if hours:
        return f"{hours}:{minutes:02d}:{secs:02d}"
    return f"{minutes}:{secs:02d}"


def _video_timestamp() -> str:
    return datetime.now().strftime("%Y%m%d-%H%M%S")


def sniff_video_container_extension(header: bytes) -> Optional[str]:
    if len(header) >= 12 and header[4:8] == b"ftyp":
        brand = header[8:12]
        if brand == b"qt  ":
            return ".mov"
        if brand.startswith(b"3gp"):
            return ".3gp"
        if brand.startswith(b"3g2"):
            return ".3g2"
        if brand.startswith(b"M4V"):
            return ".m4v"
        return ".mp4"
    if header.startswith(b"\x1a\x45\xdf\xa3"):
        ebml = header[:128].lower()
        if b"webm" in ebml:
            return ".webm"
        if b"matroska" in ebml:
            return ".mkv"
        return None
    if len(header) >= 12 and header[:4] == b"RIFF" and header[8:12] == b"AVI ":
        return ".avi"
    if header.startswith(b"FLV"):
        return ".flv"
    if header.startswith(b"OggS"):
        return ".ogv"
    if header.startswith(b"\x00\x00\x01\xba") or header.startswith(b"\x00\x00\x01\xb3"):
        return ".mpg"
    if header.startswith(ASF_HEADER):
        return ".wmv"
    if (
        len(header) > 196
        and header[4] == 0x47
        and header[196] == 0x47
    ):
        return ".m2ts"
    if (
        len(header) > 376
        and header[0] == 0x47
        and header[188] == 0x47
        and header[376] == 0x47
    ):
        return ".ts"
    return None


def detect_video_container_extension(path: Path) -> Optional[str]:
    try:
        with path.open("rb") as handle:
            header = handle.read(4096)
    except OSError:
        return None
    return sniff_video_container_extension(header)


def _extension_from_ffprobe_formats(value: str) -> Optional[str]:
    formats = [item.strip().lower() for item in value.split(",") if item.strip()]
    if "webm" in formats:
        return ".webm"
    for format_name in formats:
        suffix = FFPROBE_SUFFIX_BY_FORMAT.get(format_name)
        if suffix:
            return suffix
    return None


def _reserve_unique_path(files_dir: Path, filename: str) -> Path:
    ensure_private_dir(files_dir)
    safe_name = sanitize_filename(filename, "file.bin")
    stem = Path(safe_name).stem or "file"
    suffix = Path(safe_name).suffix
    for index in range(1, 100000):
        tag = "" if index == 1 else f"-{index}"
        max_stem_bytes = max(
            1,
            160
            - len(suffix.encode("utf-8"))
            - len(tag.encode("utf-8")),
        )
        trimmed_stem = stem
        while trimmed_stem and len(trimmed_stem.encode("utf-8")) > max_stem_bytes:
            trimmed_stem = trimmed_stem[:-1]
        candidate_name = f"{trimmed_stem or 'file'}{tag}{suffix}"
        candidate = files_dir / candidate_name
        try:
            descriptor = os.open(
                candidate,
                os.O_WRONLY | os.O_CREAT | os.O_EXCL,
                0o600,
            )
        except FileExistsError:
            continue
        os.close(descriptor)
        with contextlib.suppress(OSError):
            os.chmod(candidate, 0o600)
        return candidate
    raise MediaConversionError("could not allocate a unique stored filename")


def _adopt_downloaded_file(source: Path, files_dir: Path, preferred_name: str) -> Path:
    ensure_private_dir(files_dir)
    source_path = Path(os.path.abspath(str(source)))
    resolved_dir = files_dir.resolve()
    safe_name = sanitize_filename(preferred_name, "file.bin")
    if (
        not source_path.is_symlink()
        and source_path.parent.resolve() == resolved_dir
        and source_path.name == safe_name
    ):
        with contextlib.suppress(OSError):
            os.chmod(source_path, 0o600)
        return source_path
    target = _reserve_unique_path(files_dir, safe_name)
    try:
        try:
            os.replace(source_path, target)
        except OSError as exc:
            if exc.errno != errno.EXDEV:
                raise
            shutil.copyfile(source_path, target)
        with contextlib.suppress(OSError):
            os.chmod(target, 0o600)
    except BaseException:
        with contextlib.suppress(OSError):
            target.unlink()
        raise
    return target


def store_downloaded_file(
    source: Path,
    files_dir: Path,
    preferred_name: str,
) -> Path:
    return _adopt_downloaded_file(source, files_dir, preferred_name)


def _image_mime(data: bytes) -> Optional[str]:
    if data.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if data.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if data.startswith(b"GIF87a") or data.startswith(b"GIF89a"):
        return "image/gif"
    if len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return "image/webp"
    return None


def _image_name_for_mime(filename: str, mime_type: str) -> str:
    sanitized = sanitize_filename(Path(filename).name, "wechat.jpg")
    suffix = IMAGE_SUFFIX_BY_MIME[mime_type]
    stem = Path(sanitized).stem or "wechat"
    return stem[:120] + suffix


def compress_image_for_muse(
    data: bytes,
    filename: str,
    *,
    max_bytes: int = MAX_IMAGE_BYTES,
    max_edge: int = 1600,
) -> MuseImage:
    if not data:
        raise MediaConversionError("image is empty")
    if max_bytes <= 0 or max_bytes > MAX_IMAGE_BYTES:
        raise ValueError("max_bytes must be between 1 and 2 MiB")
    detected = _image_mime(data)
    if detected and len(data) <= max_bytes:
        return MuseImage(
            data=data,
            mime_type=detected,
            filename=_image_name_for_mime(filename, detected),
        )
    try:
        with Image.open(io.BytesIO(data)) as source:
            source.seek(0)
            if source.width * source.height > 50_000_000:
                raise MediaConversionError("image dimensions are too large")
            frame = ImageOps.exif_transpose(source)
            frame.load()
    except (UnidentifiedImageError, OSError, ValueError, Image.DecompressionBombError) as exc:
        raise MediaConversionError("image format is not supported") from exc
    if frame.mode in {"RGBA", "LA"} or (frame.mode == "P" and "transparency" in frame.info):
        rgba = frame.convert("RGBA")
        background = Image.new("RGB", rgba.size, (255, 255, 255))
        background.paste(rgba, mask=rgba.getchannel("A"))
        rgb = background
    else:
        rgb = frame.convert("RGB")
    start_edge = min(max_edge, max(rgb.size))
    qualities = (85, 75, 65, 55, 45, 35, 25, 18)
    edge = max(64, start_edge)
    while edge >= 64:
        candidate = rgb.copy()
        candidate.thumbnail((edge, edge), Image.Resampling.LANCZOS)
        for quality in qualities:
            output = io.BytesIO()
            candidate.save(
                output,
                format="JPEG",
                quality=quality,
                optimize=True,
                progressive=True,
            )
            encoded = output.getvalue()
            if len(encoded) <= max_bytes:
                return MuseImage(
                    data=encoded,
                    mime_type="image/jpeg",
                    filename=_image_name_for_mime(filename, "image/jpeg"),
                )
        if edge == 64:
            break
        edge = max(64, int(edge * 0.75))
    raise MediaConversionError("image could not be compressed within limit")


def request_size(
    text: str,
    images: Sequence[MuseImage],
    session_id: str,
    device_id: Optional[str],
) -> int:
    items: List[Dict[str, Any]] = []
    if text.strip():
        items.append({"type": "text", "text": text})
    for image in images:
        import base64

        items.append(
            {
                "type": "image",
                "mime_type": image.mime_type,
                "filename": image.filename,
                "data_base64": base64.b64encode(image.data).decode("ascii"),
            }
        )
    body: Dict[str, Any] = {
        "message": text,
        "output_modality": "text",
        "session_id": session_id,
    }
    if device_id:
        body["device_id"] = device_id
    if items:
        body["items"] = items
    return len(json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))


def fit_images_to_request(
    originals: Sequence[Tuple[bytes, str]],
    *,
    text: str,
    session_id: str,
    device_id: Optional[str],
) -> List[MuseImage]:
    if not originals:
        return []
    compressed = [
        compress_image_for_muse(data, name)
        for data, name in originals
    ]
    if request_size(text, compressed, session_id, device_id) <= MAX_REQUEST_BYTES:
        for image in compressed:
            if len(image.data) > MAX_IMAGE_BYTES:
                raise MuseValidationError("image exceeds 2 MiB")
        build_chat_body(
            text=text,
            images=compressed,
            session_id=session_id,
            device_id=device_id,
        )
        return compressed
    overhead = request_size(text, (), session_id, device_id)
    image_count = len(originals)
    if overhead + 64 * image_count >= MAX_REQUEST_BYTES:
        raise MediaConversionError("message text leaves no room for images")
    raw_budget = max(16 * 1024, ((MAX_REQUEST_BYTES - overhead) * 3 // 4) // image_count)
    cap = min(MAX_IMAGE_BYTES, raw_budget)
    last_images: List[MuseImage] = []
    for _ in range(7):
        last_images = [
            compress_image_for_muse(data, name, max_bytes=cap)
            for data, name in originals
        ]
        if request_size(text, last_images, session_id, device_id) <= MAX_REQUEST_BYTES:
            build_chat_body(
                text=text,
                images=last_images,
                session_id=session_id,
                device_id=device_id,
            )
            return last_images
        cap = max(8 * 1024, int(cap * 0.7))
    raise MediaConversionError("images could not fit within Muse's 4 MiB request limit")


def pcm16le_to_wav(pcm: bytes, sample_rate: int = 24000) -> bytes:
    total_size = 44 + len(pcm)
    header = struct.pack(
        "<4sI4s4sIHHIIHH4sI",
        b"RIFF",
        total_size - 8,
        b"WAVE",
        b"fmt ",
        16,
        1,
        1,
        sample_rate,
        sample_rate * 2,
        2,
        16,
        b"data",
        len(pcm),
    )
    return header + pcm


class SilkDecoder:
    async def decode(self, silk: bytes) -> Optional[bytes]:
        raise NotImplementedError


class GraiaxSilkDecoder(SilkDecoder):
    async def decode(self, silk: bytes) -> Optional[bytes]:
        try:
            from graiax.silkcoder import async_decode
        except ImportError:
            log.warning("SILK decoder is not installed")
            return None
        try:
            pcm = await async_decode(silk, to_wav=False, sample_rate=24000)
            return pcm16le_to_wav(pcm, 24000)
        except Exception as exc:
            log.warning("SILK conversion failed (%s)", type(exc).__name__)
            return None


class Transcriber:
    enabled = False

    async def transcribe(
        self,
        wav: bytes,
        *,
        language: Optional[str] = None,
    ) -> Optional[str]:
        return None


class DisabledTranscriber(Transcriber):
    pass


class FasterWhisperTranscriber(Transcriber):
    enabled = True

    def __init__(self, model_path: Path, default_language: Optional[str] = None) -> None:
        self.model_path = model_path
        self.default_language = default_language
        self._model: Any = None
        self._load_lock = asyncio.Lock()

    async def _load(self) -> Any:
        async with self._load_lock:
            if self._model is None:
                from faster_whisper import WhisperModel

                self._model = await asyncio.to_thread(
                    WhisperModel,
                    str(self.model_path),
                    device="cpu",
                    compute_type="int8",
                    local_files_only=True,
                )
            return self._model

    async def transcribe(
        self,
        wav: bytes,
        *,
        language: Optional[str] = None,
    ) -> Optional[str]:
        try:
            model = await self._load()
        except Exception as exc:
            log.warning("local STT model failed to load (%s)", type(exc).__name__)
            return None
        temp_path: Optional[Path] = None
        try:
            fd, raw_path = tempfile.mkstemp(prefix="wmb-stt-", suffix=".wav")
            temp_path = Path(raw_path)
            os.fchmod(fd, 0o600)
            with os.fdopen(fd, "wb") as handle:
                handle.write(wav)
            chosen_language = language or self.default_language

            def run_transcribe() -> str:
                segments, _ = model.transcribe(
                    str(temp_path),
                    language=chosen_language,
                    vad_filter=True,
                )
                return " ".join(
                    segment.text.strip() for segment in segments if segment.text.strip()
                ).strip()

            return await asyncio.to_thread(run_transcribe) or None
        except Exception as exc:
            log.warning("local STT failed (%s)", type(exc).__name__)
            return None
        finally:
            if temp_path is not None:
                with contextlib.suppress(OSError):
                    temp_path.unlink()


def build_transcriber(
    *,
    enabled: bool,
    model_path: Optional[Path],
    language: Optional[str],
) -> Transcriber:
    if not enabled:
        return DisabledTranscriber()
    if model_path is None:
        log.warning("STT_ENABLED is set but STT_MODEL_PATH is missing; STT stays off")
        return DisabledTranscriber()
    return FasterWhisperTranscriber(model_path, default_language=language)


@dataclass(frozen=True)
class ExtractedText:
    text: str
    truncated: bool


def _decode_text_bytes(data: bytes, max_chars: int) -> Optional[ExtractedText]:
    if not data:
        return None
    if data.count(b"\x00") > max(8, len(data) // 20):
        return None
    for encoding in ("utf-8-sig", "gb18030"):
        try:
            decoded = data.decode(encoding)
            break
        except UnicodeDecodeError:
            continue
    else:
        decoded = data.decode("latin-1", errors="replace")
    normalized = decoded.replace("\x00", "").strip()
    if not normalized:
        return None
    if len(normalized) > max_chars:
        return ExtractedText(normalized[:max_chars], True)
    return ExtractedText(normalized, False)


def extract_file_text_sync(path: Path, max_chars: int) -> Optional[ExtractedText]:
    suffix = path.suffix.lower()
    try:
        if suffix in TEXT_EXTENSIONS or path.stat().st_size <= 256 * 1024 and suffix == "":
            return _decode_text_bytes(path.read_bytes(), max_chars)
        if suffix == ".pdf":
            from pypdf import PdfReader

            reader = PdfReader(str(path))
            parts: List[str] = []
            length = 0
            for page_index, page in enumerate(reader.pages):
                if page_index >= 100:
                    break
                text = (page.extract_text() or "").strip()
                if not text:
                    continue
                parts.append(text)
                length += len(text)
                if length >= max_chars:
                    return ExtractedText("\n\n".join(parts)[:max_chars], True)
            combined = "\n\n".join(parts).strip()
            return ExtractedText(combined, False) if combined else None
        if suffix in {".docx", ".xlsx", ".pptx", ".odt"}:
            with zipfile.ZipFile(path) as archive:
                if sum(item.file_size for item in archive.infolist()) > 100 * 1024 * 1024:
                    log.warning("office document exceeds safe uncompressed size")
                    return None
        if suffix == ".docx":
            from docx import Document

            document = Document(str(path))
            parts = [paragraph.text for paragraph in document.paragraphs if paragraph.text.strip()]
            for table in document.tables:
                for row in table.rows:
                    values = [cell.text.strip() for cell in row.cells]
                    if any(values):
                        parts.append(" | ".join(values))
            combined = "\n".join(parts).strip()
            if not combined:
                return None
            return ExtractedText(
                combined[:max_chars], len(combined) > max_chars
            )
        if suffix == ".xlsx":
            from openpyxl import load_workbook

            workbook = load_workbook(str(path), read_only=True, data_only=True)
            parts = []
            length = 0
            try:
                for sheet in workbook.worksheets[:10]:
                    parts.append(f"[{sheet.title}]")
                    for row in sheet.iter_rows(max_row=200, max_col=50, values_only=True):
                        values = [str(value) for value in row if value is not None]
                        if not values:
                            continue
                        line = " | ".join(values)
                        parts.append(line)
                        length += len(line)
                        if length >= max_chars:
                            combined = "\n".join(parts)
                            return ExtractedText(combined[:max_chars], True)
            finally:
                workbook.close()
            combined = "\n".join(parts).strip()
            return ExtractedText(combined, False) if combined else None
        if suffix == ".pptx":
            from pptx import Presentation

            presentation = Presentation(str(path))
            parts = []
            for index, slide in enumerate(presentation.slides, start=1):
                if index > 100:
                    break
                slide_parts = []
                for shape in slide.shapes:
                    text = getattr(shape, "text", "")
                    if isinstance(text, str) and text.strip():
                        slide_parts.append(text.strip())
                if slide_parts:
                    parts.append(f"[幻灯片 {index}]\n" + "\n".join(slide_parts))
            combined = "\n\n".join(parts).strip()
            if not combined:
                return None
            return ExtractedText(
                combined[:max_chars], len(combined) > max_chars
            )
        if suffix == ".odt":
            with zipfile.ZipFile(path) as archive:
                content = archive.read("content.xml")
            root = ElementTree.fromstring(content)
            text_parts = [
                element.text
                for element in root.iter()
                if element.text and element.text.strip()
            ]
            combined = " ".join(text_parts).strip()
            if not combined:
                return None
            return ExtractedText(
                combined[:max_chars], len(combined) > max_chars
            )
    except Exception as exc:
        log.info("text extraction failed for %s (%s)", suffix or "no-extension", type(exc).__name__)
        return None
    return None


async def extract_file_text(path: Path, max_chars: int) -> Optional[ExtractedText]:
    return await asyncio.to_thread(extract_file_text_sync, path, max_chars)


FFmpegRun = Callable[[Sequence[str], float], Any]


class FfmpegMedia:
    def __init__(
        self,
        *,
        ffmpeg_bin: str = "ffmpeg",
        ffprobe_bin: str = "ffprobe",
        timeout_s: float = 45.0,
        runner: Optional[FFmpegRun] = None,
    ) -> None:
        self.ffmpeg_bin = ffmpeg_bin
        self.ffprobe_bin = ffprobe_bin
        self.timeout_s = timeout_s
        self._runner = runner or self._default_runner

    @staticmethod
    async def _default_runner(
        args: Sequence[str],
        timeout_s: float,
    ) -> Tuple[int, bytes, bytes]:
        process = await asyncio.create_subprocess_exec(
            *args,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            stdout, stderr = await asyncio.wait_for(
                process.communicate(), timeout=timeout_s
            )
        except asyncio.TimeoutError:
            process.kill()
            await process.wait()
            return 124, b"", b"timeout"
        return process.returncode or 0, stdout, stderr

    async def _run(self, args: Sequence[str]) -> Tuple[int, bytes, bytes]:
        try:
            result = await self._runner(args, self.timeout_s)
            if isinstance(result, tuple) and len(result) == 3:
                return int(result[0]), bytes(result[1]), bytes(result[2])
        except Exception as exc:
            log.warning("ffmpeg invocation failed (%s)", type(exc).__name__)
        return 1, b"", b""

    async def probe_duration(self, video_path: Path) -> Optional[float]:
        returncode, stdout, _ = await self._run(
            [
                self.ffprobe_bin,
                "-v",
                "error",
                "-show_entries",
                "format=duration",
                "-of",
                "default=noprint_wrappers=1:nokey=1",
                str(video_path),
            ]
        )
        if returncode != 0:
            return None
        try:
            value = float(stdout.decode("ascii", errors="ignore").strip().splitlines()[0])
            return value if value >= 0 else None
        except (ValueError, IndexError):
            return None

    async def probe_container_extension(self, video_path: Path) -> Optional[str]:
        returncode, stdout, _ = await self._run(
            [
                self.ffprobe_bin,
                "-v",
                "error",
                "-show_entries",
                "format=format_name",
                "-of",
                "default=noprint_wrappers=1:nokey=1",
                str(video_path),
            ]
        )
        if returncode != 0:
            return None
        value = stdout.decode("ascii", errors="ignore").strip().splitlines()
        if not value:
            return None
        return _extension_from_ffprobe_formats(value[0])

    async def extract_frames(
        self,
        video_path: Path,
        output_dir: Path,
        *,
        max_frames: int = 3,
    ) -> List[Path]:
        duration = await self.probe_duration(video_path)
        if duration is not None and duration >= 1.0:
            fractions = (0.1, 0.5, 0.9)
            timestamps = [duration * fraction for fraction in fractions[:max_frames]]
        else:
            timestamps = [0.0]
        output_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        frames: List[Path] = []
        for index, timestamp in enumerate(timestamps):
            output_path = output_dir / f"frame-{index}.jpg"
            returncode, _, _ = await self._run(
                [
                    self.ffmpeg_bin,
                    "-hide_banner",
                    "-loglevel",
                    "error",
                    "-nostdin",
                    "-y",
                    "-ss",
                    f"{timestamp:.3f}",
                    "-i",
                    str(video_path),
                    "-frames:v",
                    "1",
                    "-vf",
                    "scale='min(1600,iw)':-2",
                    "-q:v",
                    "2",
                    str(output_path),
                ]
            )
            if returncode == 0 and output_path.is_file() and output_path.stat().st_size > 0:
                frames.append(output_path)
        return frames

    async def extract_audio_wav(self, video_path: Path, output_path: Path) -> bool:
        returncode, _, _ = await self._run(
            [
                self.ffmpeg_bin,
                "-hide_banner",
                "-loglevel",
                "error",
                "-nostdin",
                "-y",
                "-i",
                str(video_path),
                "-vn",
                "-ac",
                "1",
                "-ar",
                "16000",
                "-c:a",
                "pcm_s16le",
                str(output_path),
            ]
        )
        return returncode == 0 and output_path.is_file() and output_path.stat().st_size > 44


@dataclass(frozen=True)
class ConvertedMessage:
    text: str
    images: Tuple[MuseImage, ...]


class MessageConverter:
    def __init__(
        self,
        *,
        ilink: IlinkClient,
        files_dir: Path,
        media_dir: Path,
        max_inbound_file_bytes: int,
        max_download_bytes: int,
        max_extracted_text_chars: int,
        transcriber: Transcriber,
        ffmpeg: Optional[FfmpegMedia] = None,
        silk_decoder: Optional[SilkDecoder] = None,
    ) -> None:
        self.ilink = ilink
        self.files_dir = files_dir
        self.media_dir = media_dir
        self.max_inbound_file_bytes = max_inbound_file_bytes
        self.max_download_bytes = max_download_bytes
        self.max_extracted_text_chars = max_extracted_text_chars
        self.transcriber = transcriber
        self.ffmpeg = ffmpeg or FfmpegMedia()
        self.silk_decoder = silk_decoder or GraiaxSilkDecoder()

    async def _download(
        self,
        item: Mapping[str, Any],
        destination: Path,
        max_bytes: int,
    ) -> DownloadedMedia:
        return await self.ilink.download_item(
            item,
            destination_dir=destination,
            max_bytes=max_bytes,
        )

    async def _voice_part(
        self,
        item: Mapping[str, Any],
    ) -> str:
        voice = item.get("voice_item")
        voice_map = voice if isinstance(voice, dict) else {}
        server_text = voice_map.get("text")
        if isinstance(server_text, str) and server_text.strip():
            return f"[语音] {wechat_codes_to_unicode(server_text.strip())}"
        try:
            downloaded = await self._download(
                item, self.files_dir, self.max_download_bytes
            )
        except Exception as exc:
            log.warning("voice download failed (%s)", type(exc).__name__)
            return "[语音]"
        stored_audio = _adopt_downloaded_file(
            downloaded.path,
            self.files_dir,
            downloaded.filename,
        )
        try:
            wav = await self.silk_decoder.decode(stored_audio.read_bytes())
        except Exception as exc:
            log.warning("voice decode failed (%s)", type(exc).__name__)
            wav = None
        if wav is not None:
            wav_path = _reserve_unique_path(
                self.files_dir,
                f"{Path(stored_audio.name).stem}.wav",
            )
            try:
                atomic_write_bytes(wav_path, wav)
            except Exception as exc:
                with contextlib.suppress(OSError):
                    wav_path.unlink()
                log.warning("voice wav save failed (%s)", type(exc).__name__)
        return "[语音]"

    async def _file_part(
        self,
        item: Mapping[str, Any],
    ) -> str:
        file_item = item.get("file_item")
        file_map = file_item if isinstance(file_item, dict) else {}
        raw_name = file_map.get("file_name")
        display_name = sanitize_filename(raw_name if isinstance(raw_name, str) else "file.bin")
        declared_size = file_map.get("len")
        declared_bytes: Optional[int] = None
        if isinstance(declared_size, (str, int)) and not isinstance(declared_size, bool):
            if str(declared_size).isdigit():
                declared_bytes = int(declared_size)
        if declared_bytes is not None and declared_bytes > self.max_inbound_file_bytes:
            return (
                f"[文件] {display_name}（{format_human_size(declared_bytes)}，未下载）"
            )
        try:
            downloaded = await self._download(
                item, self.files_dir, self.max_inbound_file_bytes
            )
        except Exception as exc:
            log.warning("file download failed (%s)", type(exc).__name__)
            if declared_bytes is not None:
                return (
                    f"[文件] {display_name}（{format_human_size(declared_bytes)}，下载失败）"
                )
            return f"[文件] {display_name}（下载失败）"
        stored_path = _adopt_downloaded_file(
            downloaded.path,
            self.files_dir,
            downloaded.filename,
        )
        return (
            f"[文件] {stored_path.name}（{format_human_size(stored_path.stat().st_size)}）"
        )

    async def _video_container_extension(
        self,
        downloaded: DownloadedMedia,
    ) -> str:
        detected = detect_video_container_extension(downloaded.path)
        if detected:
            return detected
        probe = getattr(self.ffmpeg, "probe_container_extension", None)
        if callable(probe):
            try:
                probed = await probe(downloaded.path)
                if probed in VIDEO_CONTAINER_SUFFIXES:
                    return probed
            except Exception as exc:
                log.warning("video container probe failed (%s)", type(exc).__name__)
        return VIDEO_SUFFIX_BY_MIME.get(downloaded.mime_type.lower(), ".mp4")

    async def _video_part(
        self,
        item: Mapping[str, Any],
    ) -> str:
        try:
            downloaded = await self._download(
                item, self.files_dir, self.max_download_bytes
            )
        except Exception as exc:
            log.warning("video download failed (%s)", type(exc).__name__)
            return "[视频]"
        extension = await self._video_container_extension(downloaded)
        stored_name = f"video-{_video_timestamp()}{extension}"
        stored_path = _adopt_downloaded_file(
            downloaded.path,
            self.files_dir,
            stored_name,
        )
        duration: Optional[float] = None
        try:
            duration = await self.ffmpeg.probe_duration(stored_path)
        except Exception as exc:
            log.warning("video duration probe failed (%s)", type(exc).__name__)
        duration_text = format_video_duration(duration)
        return f"[视频 {duration_text}]" if duration_text else "[视频]"

    async def convert(
        self,
        message: Mapping[str, Any],
        *,
        session_id: str,
        device_id: Optional[str],
        quote_lookup: Callable[[str], Optional[Mapping[str, Any]]],
    ) -> ConvertedMessage:
        items = message.get("item_list")
        item_list = items if isinstance(items, list) else []
        parts: List[str] = []
        raw_images: List[Tuple[bytes, str]] = []
        quote_seen = False
        for raw_item in item_list:
            item = raw_item if isinstance(raw_item, dict) else {}
            reference = item.get("ref_msg")
            if isinstance(reference, dict) and not quote_seen:
                parts.append(
                    wechat_codes_to_unicode(
                        render_quote(reference, quote_lookup)
                    )
                )
                quote_seen = True
            item_type = item.get("type")
            if item_type == 1:
                text_item = item.get("text_item")
                text_map = text_item if isinstance(text_item, dict) else {}
                text_value = text_map.get("text")
                if isinstance(text_value, str) and text_value.strip():
                    parts.append(
                        wechat_codes_to_unicode(text_value.strip())
                    )
            elif item_type == 2:
                if len(raw_images) >= MAX_INBOUND_IMAGES:
                    parts.append(f"[图片较多，只附上了前 {MAX_INBOUND_IMAGES} 张]")
                    continue
                downloaded: Optional[DownloadedMedia] = None
                try:
                    downloaded = await self._download(
                        item, self.media_dir / "inbound", self.max_download_bytes
                    )
                    image_bytes = downloaded.path.read_bytes()
                    raw_images.append((image_bytes, downloaded.filename))
                except Exception as exc:
                    log.warning("image download failed (%s)", type(exc).__name__)
                    parts.append("[图片，下载失败]")
                finally:
                    if downloaded is not None:
                        with contextlib.suppress(OSError):
                            downloaded.path.unlink()
            elif item_type == 3:
                parts.append(await self._voice_part(item))
            elif item_type == 4:
                parts.append(await self._file_part(item))
            elif item_type == 5:
                parts.append(await self._video_part(item))
            elif item_type in (11, 12):
                continue
            else:
                parts.append("[暂不支持这类微信消息]")
        text = "\n\n".join(part for part in parts if part).strip()
        image_originals: List[Tuple[bytes, str]] = []
        prepared_images: List[MuseImage] = []
        for image_bytes, filename in raw_images:
            try:
                prepared_images.append(
                    compress_image_for_muse(
                        image_bytes, filename, max_bytes=MAX_IMAGE_BYTES
                    )
                )
                image_originals.append((image_bytes, filename))
            except MediaConversionError:
                text = (text + "\n\n[部分图片无法处理，未附上]").strip()
        images: List[MuseImage] = []
        if image_originals:
            try:
                if request_size(text, prepared_images, session_id, device_id) <= MAX_REQUEST_BYTES:
                    build_chat_body(
                        text=text,
                        images=prepared_images,
                        session_id=session_id,
                        device_id=device_id,
                    )
                    images = prepared_images
                else:
                    images = fit_images_to_request(
                        image_originals,
                        text=text,
                        session_id=session_id,
                        device_id=device_id,
                    )
            except (MediaConversionError, MuseValidationError):
                log.warning("image batch could not fit Muse request limits")
                text = (text + "\n\n[图片过大，未附上]").strip()
                images = []
        if not text and not images:
            text = "[空消息]"
        return ConvertedMessage(text=text, images=tuple(images))


def lookup_quote_from_store(
    cache: Any,
    reference_id: str,
) -> Optional[Mapping[str, Any]]:
    value = cache.get(reference_id)
    return value if isinstance(value, dict) else None

