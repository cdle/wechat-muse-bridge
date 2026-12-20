from __future__ import annotations

import asyncio
import base64
import contextlib
import json
import logging
import os
import tempfile
from pathlib import Path
from typing import Any, AsyncIterator, Dict, List, Optional

import httpx
import pytest
from musegadget.noise import Header

from wechat_muse_bridge.muse_client import (
    MAX_IMAGE_BYTES,
    MuseAccount,
    MuseAuthError,
    MuseBackend,
    MuseClient,
    MuseCredentials,
    MuseHttpError,
    MuseImage,
    MuseSendUncertain,
    MuseTunnelMedia,
    MuseTunnelMediaError,
    MuseValidationError,
    MuseVM,
    MuseWakeResult,
    NdjsonEventDecoder,
    build_chat_body,
    load_credentials,
    owned_vm_media_path,
    select_vm,
)
from wechat_muse_bridge.muse_web import MuseWebCookieError


class _LogHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__(level=logging.INFO)
        self.messages: List[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.messages.append(record.getMessage())


@contextlib.contextmanager
def _capture_logs():
    logger = logging.getLogger("wechat_muse_bridge")
    handler = _LogHandler()
    previous_level = logger.level
    logger.setLevel(logging.INFO)
    logger.addHandler(handler)
    try:
        yield handler.messages
    finally:
        logger.removeHandler(handler)
        logger.setLevel(previous_level)


def write_credentials(directory: Path, *, node_id: str = "gadget-abcdef") -> None:
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "identity.json").write_text(
        json.dumps({"mac": "02:00:00:ab:cd:ef"}), encoding="utf-8"
    )
    (directory / "pairing.json").write_text(
        json.dumps(
            {
                "access_token": "access-old",
                "refresh_token": "hatch_refresh:refresh-old",
                "node_id": node_id,
                "sdk_token_hint": "test-sdk-val",
                "api_url_v2": "https://api.muse.ai",
                "noise_host": "hatch.metaaivm.com",
                "access_token_saved_at": 100,
                "preferred_vm_id": "vm-preferred",
                "preserved": {"keep": True},
            }
        ),
        encoding="utf-8",
    )
    (directory / "sdk_token").write_text("test-sdk-val\n", encoding="utf-8")


def credentials(directory: Path) -> MuseCredentials:
    return MuseCredentials(
        directory=directory,
        access_token="access",
        refresh_token="hatch_refresh:refresh",
        device_id="gadget-abcdef",
        identity_mac="02:00:00:ab:cd:ef",
        sdk_token="test-sdk-val",
        sdk_token_hint="test-sdk-val",
        api_url="https://api.muse.ai",
        noise_host="hatch.metaaivm.com",
        saved_at=100.0,
        preferred_vm_id="vm-preferred",
    )


def test_load_credentials_checks_official_layout_and_hosts(tmp_path: Path) -> None:
    write_credentials(tmp_path)
    pairing_path = tmp_path / "pairing.json"
    pairing = json.loads(pairing_path.read_text())
    pairing["api_url_v2"] = "https://evil.example"
    pairing["noise_host"] = "evil.example"
    pairing_path.write_text(json.dumps(pairing), encoding="utf-8")
    loaded = load_credentials(tmp_path)
    assert loaded.device_id == "gadget-abcdef"
    assert loaded.api_url == "https://api.muse.ai"
    assert loaded.noise_host == "hatch.metaaivm.com"
    assert loaded.preferred_vm_id == "vm-preferred"


@pytest.mark.asyncio
async def test_account_refreshes_on_401_and_persists_rotated_tokens(tmp_path: Path) -> None:
    write_credentials(tmp_path, node_id="gadget-abcdef")
    calls: List[Dict[str, Any]] = []
    fetch_count = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal fetch_count
        calls.append(
            {
                "path": request.url.path,
                "auth": request.headers.get("authorization"),
                "body": json.loads(request.content) if request.content else None,
            }
        )
        if request.url.path == "/fetch_vms":
            fetch_count += 1
            if fetch_count == 1:
                return httpx.Response(401, json={"error": "stale"})
            return httpx.Response(
                200,
                json={
                    "vm_list": [
                        {
                            "vm_id": "vm-preferred",
                            "vm_name": "preferred",
                            "vm_ws_url": "wss://vm-preferred.example/v1/noise",
                            "vm_auth_token": "vm-token-one",
                            "default": False,
                        },
                        {
                            "vm_id": "vm-default",
                            "vm_name": "default",
                            "vm_ws_url": "wss://vm-default.example/v1/noise",
                            "vm_auth_token": "vm-token-two",
                            "default": True,
                        },
                    ]
                },
            )
        if request.url.path == "/device_token/refresh":
            return httpx.Response(
                200,
                json={
                    "payload": {
                        "access_token": "access-new",
                        "refresh_token": "hatch_refresh:refresh-new",
                    }
                },
            )
        raise AssertionError("unexpected request")

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    loaded = load_credentials(tmp_path)
    account = MuseAccount(
        tmp_path,
        client=http_client,
        credentials=loaded,
        clock=lambda: 1000.0,
    )
    vms = await account.list_vms()
    assert [vm.vm_id for vm in vms] == ["vm-preferred", "vm-default"]
    assert calls[0]["auth"] == "Bearer access-old"
    assert calls[1]["path"] == "/device_token/refresh"
    assert calls[1]["auth"] == "Bearer hatch_refresh:refresh-old"
    assert calls[1]["body"] == {
        "device_id": "gadget-abcdef",
        "sdk_token": "test-sdk-val",
    }
    assert calls[2]["auth"] == "Bearer access-new"
    pairing = json.loads((tmp_path / "pairing.json").read_text())
    assert pairing["access_token"] == "access-new"
    assert pairing["refresh_token"] == "hatch_refresh:refresh-new"
    assert pairing["preserved"] == {"keep": True}
    await http_client.aclose()


@pytest.mark.asyncio
async def test_account_does_not_rotate_tokens_repeatedly_after_rejection(tmp_path: Path) -> None:
    write_credentials(tmp_path)
    refresh_calls = 0
    fetch_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal refresh_calls, fetch_calls
        if request.url.path == "/fetch_vms":
            fetch_calls += 1
            return httpx.Response(401, json={"error": "rejected"})
        if request.url.path == "/device_token/refresh":
            refresh_calls += 1
            return httpx.Response(
                200,
                json={
                    "access_token": "fixture-access-new",
                    "refresh_token": "hatch_refresh:fixture-refresh-new",
                },
            )
        raise AssertionError("unexpected request")

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    loaded = load_credentials(tmp_path)
    account = MuseAccount(
        tmp_path,
        client=http_client,
        credentials=loaded,
        clock=lambda: 1000.0,
    )
    with pytest.raises(MuseHttpError):
        await account.list_vms()
    with pytest.raises(MuseAuthError):
        await account.list_vms()
    assert refresh_calls == 1
    assert fetch_calls == 3
    await http_client.aclose()


def test_vm_selection_prefers_forced_then_preferred_then_default() -> None:
    vms = [
        MuseVM("a", "a", "wss://a.example", "token-a", False),
        MuseVM("b", "b", "wss://b.example", "token-b", True),
    ]
    assert select_vm(vms, forced_vm_id="a", preferred_vm_id="b").vm_id == "a"
    assert select_vm(vms, preferred_vm_id="a").vm_id == "a"
    assert select_vm(vms).vm_id == "b"


def test_build_chat_body_matches_muse_items_and_limits() -> None:
    image = MuseImage(b"jpeg-data", "image/jpeg", "photo.jpg")
    body = build_chat_body(
        text="look",
        images=[image],
        session_id="session-fixed",
        device_id="gadget-abcdef",
    )
    assert body["session_id"] == "session-fixed"
    assert body["device_id"] == "gadget-abcdef"
    assert body["items"][0] == {"type": "text", "text": "look"}
    assert body["items"][1]["data_base64"] == base64.b64encode(b"jpeg-data").decode()
    with pytest.raises(MuseValidationError):
        build_chat_body(
            text="",
            images=[MuseImage(b"x" * (MAX_IMAGE_BYTES + 1), "image/jpeg", "x.jpg")],
            session_id="session-fixed",
            device_id="gadget-abcdef",
        )
    with pytest.raises(MuseValidationError):
        build_chat_body(
            text="",
            images=[MuseImage(b"x", "image/heic", "x.heic")],
            session_id="session-fixed",
            device_id="gadget-abcdef",
        )


def test_ndjson_decoder_handles_split_utf8_and_sequence_replay() -> None:
    decoder = NdjsonEventDecoder()
    first = json.dumps(
        {
            "type": "event",
            "event": "delta.text_append",
            "seq": 2,
            "payload": {"text": "你好"},
        },
        ensure_ascii=False,
    ).encode("utf-8") + b"\n"
    replay = (
        json.dumps(
            {"type": "event", "event": "delta.text_append", "seq": 2, "payload": {}}
        ).encode()
        + b"\n"
    )
    malformed = b"not-json\n"
    split_at = first.index("你".encode("utf-8")) + 1
    events = decoder.feed(first[:split_at])
    events += decoder.feed(first[split_at:] + replay + malformed)
    assert len(events) == 1
    assert events[0].event == "delta.text_append"
    assert events[0].payload["text"] == "你好"


class FakeStream:
    def __init__(
        self,
        chunks: List[bytes],
        status: int = 200,
        *,
        headers: Optional[List[Any]] = None,
        delay_s: float = 0.0,
    ) -> None:
        self._chunks = chunks
        self.status = status
        self.headers = headers or []
        self.delay_s = delay_s

    async def __aenter__(self) -> "FakeStream":
        return self

    async def __aexit__(self, exc_type, exc, traceback) -> None:
        return None

    def __aiter__(self) -> AsyncIterator[bytes]:
        async def iterate() -> AsyncIterator[bytes]:
            for chunk in self._chunks:
                if self.delay_s:
                    await asyncio.sleep(self.delay_s)
                yield chunk

        return iterate()


class FakeSession:
    def __init__(
        self,
        chunks: Optional[List[bytes]] = None,
        request_error: bool = False,
        *,
        stream_status: int = 200,
        stream_headers: Optional[List[Any]] = None,
        stream_delay_s: float = 0.0,
    ) -> None:
        self.stop_event: Optional[asyncio.Event] = None
        self.chunks = chunks or []
        self.request_error = request_error
        self.stream_status = stream_status
        self.stream_headers = stream_headers or []
        self.stream_delay_s = stream_delay_s
        self.request_calls = 0
        self.request_args: List[Any] = []
        self.request_kwargs: List[Dict[str, Any]] = []
        self.stream_args: List[Any] = []
        self.stream_kwargs: List[Dict[str, Any]] = []

    async def run(self, stop: asyncio.Event) -> str:
        self.stop_event = stop
        await stop.wait()
        return "stopped"

    async def wait_transport_ready(self, timeout: float = 20.0) -> None:
        return None

    def stream_http(self, *args: Any, **kwargs: Any) -> FakeStream:
        self.stream_args.append(args)
        self.stream_kwargs.append(kwargs)
        return FakeStream(
            self.chunks,
            status=self.stream_status,
            headers=self.stream_headers,
            delay_s=self.stream_delay_s,
        )

    async def request(self, *args: Any, **kwargs: Any) -> Dict[str, Any]:
        self.request_calls += 1
        self.request_args.append(args)
        self.request_kwargs.append(kwargs)
        if self.request_error:
            raise ConnectionError("fixture send failed")
        return {
            "ok": True,
            "status": 200,
            "response": {"result": {"message_id": "ack-1"}},
        }


class FakeTunnelFallback:
    name = "web"

    def __init__(
        self,
        *,
        payload: bytes = b"fallback-media",
        mime_type: str = "image/png",
        error: Optional[BaseException] = None,
        start_error: Optional[BaseException] = None,
        health: Optional[Dict[str, Any]] = None,
    ) -> None:
        self.payload = payload
        self.mime_type = mime_type
        self.error = error
        self.start_error = start_error
        self.health_data = health or {
            "muse_backend": "web",
            "muse_backend_degraded": False,
            "muse_auth_state": "ok",
        }
        self.start_calls = 0
        self.close_calls = 0
        self.calls: List[Dict[str, Any]] = []

    async def start(self) -> None:
        self.start_calls += 1
        if self.start_error is not None:
            raise self.start_error

    async def close(self) -> None:
        self.close_calls += 1

    def health(self) -> Dict[str, Any]:
        return dict(self.health_data)

    async def download_tunnel_media(
        self,
        url: str,
        *,
        vm_id: Optional[str],
        destination_dir: Path,
        max_bytes: int,
        timeout_s: float = 60.0,
    ) -> MuseTunnelMedia:
        self.calls.append(
            {
                "url": url,
                "vm_id": vm_id,
                "destination_dir": destination_dir,
                "max_bytes": max_bytes,
                "timeout_s": timeout_s,
            }
        )
        if self.error is not None:
            raise self.error
        destination_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        descriptor, raw_path = tempfile.mkstemp(
            prefix=".fallback-",
            suffix=".part",
            dir=str(destination_dir),
        )
        os.fchmod(descriptor, 0o600)
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(self.payload)
        return MuseTunnelMedia(
            path=Path(raw_path),
            mime_type=self.mime_type,
            size=len(self.payload),
            host=f"{vm_id}.metaaivm.com",
            via="web",
        )


def attached_tunnel_client(
    tmp_path: Path,
    session: FakeSession,
    *,
    vm_id: str = "vm-uuid",
    media_fallback: Optional[Any] = None,
) -> MuseClient:
    client = MuseClient(
        credentials_dir=tmp_path,
        session_id="session-fixed",
        session_factory=lambda creds, vm: session,
        media_fallback=media_fallback,
    )
    client._session = session
    client._credentials = credentials(tmp_path)
    client._connected.set()
    client.connected = True
    client.vm_id_current = vm_id
    return client


def test_owned_vm_media_path_is_bound_to_current_vm_and_media_namespace() -> None:
    vm_id = "11111111-1111-4111-8111-111111111111"
    assert owned_vm_media_path(
        f"https://{vm_id}.metaaivm.com/media/raw/workspace/a.webp?sig=1",
        vm_id,
    ) == "/media/raw/workspace/a.webp?sig=1"
    assert owned_vm_media_path(
        f"https://{vm_id}.metaaivm.com/media/raw/a.webp?sig=a%2Fb&exp=2",
        vm_id,
    ) == "/media/raw/a.webp?sig=a%2Fb&exp=2"
    invalid = (
        "https://other-vm.metaaivm.com/media/raw/a.webp",
        "https://metaaivm.com/media/raw/a.webp",
        f"https://user@{vm_id}.metaaivm.com/media/raw/a.webp",
        f"http://{vm_id}.metaaivm.com/media/raw/a.webp",
        f"https://{vm_id}.metaaivm.com:444/media/raw/a.webp",
        f"https://{vm_id}.metaaivm.com/api/gadget/me",
        f"https://{vm_id}.metaaivm.com/media/../secret",
        f"https://{vm_id}.metaaivm.com/media/%2e%2e/secret",
        f"https://{vm_id}.metaaivm.com/media/raw/a%20b.webp",
        f"https://{vm_id}.metaaivm.com/media/raw/a%252eb.webp",
        f"https://{vm_id}.metaaivm.com/media/",
        f"https://{vm_id}.metaaivm.com/media/raw/a.webp?sig=a b",
        f"https://{vm_id}.metaaivm.com/media/raw/a.webp?sig={'a' * 8193}",
    )
    for url in invalid:
        assert owned_vm_media_path(url, vm_id) is None, url
    assert owned_vm_media_path(
        f"https://{vm_id}.metaaivm.com/media/raw/a.webp",
        "different-vm",
    ) is None


@pytest.mark.asyncio
async def test_tunnel_media_download_streams_path_and_query_to_private_file(
    tmp_path: Path,
) -> None:
    vm_id = "vm-uuid"
    fake_session = FakeSession(
        [b"abc", b"def"],
        stream_headers=[
            Header("Content-Type", "image/webp"),
            Header("Content-Length", "6"),
        ],
    )
    client = attached_tunnel_client(tmp_path, fake_session, vm_id=vm_id)
    files_dir = tmp_path / "files"
    result = await client.download_tunnel_media(
        f"https://{vm_id}.metaaivm.com/media/raw/x.webp?signature=secret",
        destination_dir=files_dir,
        max_bytes=6,
        timeout_s=1.0,
    )
    assert isinstance(result, MuseTunnelMedia)
    assert result.path.read_bytes() == b"abcdef"
    assert result.mime_type == "image/webp"
    assert result.size == 6
    assert result.host == f"{vm_id}.metaaivm.com"
    assert result.path.stat().st_mode & 0o077 == 0
    assert fake_session.stream_args == [
        ("GET", "/media/raw/x.webp?signature=secret")
    ]
    assert fake_session.stream_kwargs[0]["max_buffer_bytes"] == 1024 * 1024
    assert [path.name for path in files_dir.iterdir()] == [result.path.name]


@pytest.mark.asyncio
async def test_tunnel_media_download_rejects_non_200_and_cleans_temp(
    tmp_path: Path,
) -> None:
    fake_session = FakeSession(
        [b"denied"],
        stream_status=403,
    )
    client = attached_tunnel_client(tmp_path, fake_session)
    files_dir = tmp_path / "files"
    with pytest.raises(MuseTunnelMediaError) as raised:
        await client.download_tunnel_media(
            "https://vm-uuid.metaaivm.com/media/raw/x.webp?signature=header-secret",
            destination_dir=files_dir,
            max_bytes=100,
        )
    assert raised.value.status == 403
    assert "header-secret" not in str(raised.value)
    assert list(files_dir.iterdir()) == []


@pytest.mark.asyncio
async def test_tunnel_media_download_enforces_streaming_size_limit(
    tmp_path: Path,
) -> None:
    fake_session = FakeSession([b"1234", b"56"])
    client = attached_tunnel_client(tmp_path, fake_session)
    files_dir = tmp_path / "files"
    with pytest.raises(MuseTunnelMediaError):
        await client.download_tunnel_media(
            "https://vm-uuid.metaaivm.com/media/raw/x.webp",
            destination_dir=files_dir,
            max_bytes=5,
        )
    assert list(files_dir.iterdir()) == []


@pytest.mark.asyncio
async def test_tunnel_media_download_timeout_cleans_temp(tmp_path: Path) -> None:
    fake_session = FakeSession([b"x"], stream_delay_s=0.2)
    client = attached_tunnel_client(tmp_path, fake_session)
    files_dir = tmp_path / "files"
    with pytest.raises(asyncio.TimeoutError):
        await client.download_tunnel_media(
            "https://vm-uuid.metaaivm.com/media/raw/x.webp",
            destination_dir=files_dir,
            max_bytes=100,
            timeout_s=0.01,
        )
    assert list(files_dir.iterdir()) == []


@pytest.mark.asyncio
async def test_tunnel_media_download_rejects_foreign_vm_without_io(
    tmp_path: Path,
) -> None:
    fake_session = FakeSession([b"x"])
    client = attached_tunnel_client(tmp_path, fake_session, vm_id="vm-a")
    files_dir = tmp_path / "files"
    with pytest.raises(MuseTunnelMediaError):
        await client.download_tunnel_media(
            "https://vm-b.metaaivm.com/media/raw/x.webp",
            destination_dir=files_dir,
            max_bytes=100,
        )
    assert fake_session.stream_args == []
    assert not files_dir.exists()


@pytest.mark.asyncio
async def test_dual_tunnel_media_primary_success_skips_cookie_fallback(
    tmp_path: Path,
) -> None:
    vm_id = "vm-uuid"
    primary = FakeSession(
        [b"gadget-media"],
        stream_headers=[
            Header("Content-Type", "image/png"),
            Header("Content-Length", "12"),
        ],
    )
    fallback = FakeTunnelFallback(
        error=AssertionError("cookie fallback must not be used"),
    )
    client = attached_tunnel_client(
        tmp_path,
        primary,
        vm_id=vm_id,
        media_fallback=fallback,
    )
    result = await client.download_tunnel_media(
        f"https://{vm_id}.metaaivm.com/media/raw/x.png",
        destination_dir=tmp_path / "files",
        max_bytes=100,
    )
    assert result.via == "gadget"
    assert result.path.read_bytes() == b"gadget-media"
    assert fallback.calls == []
    await client.close()
    assert fallback.close_calls == 1


@pytest.mark.asyncio
async def test_dual_tunnel_media_falls_back_to_cookie_after_gadget_403(
    tmp_path: Path,
) -> None:
    vm_id = "vm-uuid"
    primary = FakeSession([b"denied"], stream_status=403)
    fallback = FakeTunnelFallback(payload=b"cookie-media")
    client = attached_tunnel_client(
        tmp_path,
        primary,
        vm_id=vm_id,
        media_fallback=fallback,
    )
    await client._ensure_media_fallback_started()
    await client._ensure_media_fallback_started()
    assert fallback.start_calls == 1

    url = f"https://{vm_id}.metaaivm.com/media/raw/x.png?signature=secret"
    files_dir = tmp_path / "files"
    result = await client.download_tunnel_media(
        url,
        destination_dir=files_dir,
        max_bytes=100,
        timeout_s=2.0,
    )
    assert result.via == "web"
    assert result.path.read_bytes() == b"cookie-media"
    assert primary.stream_args == [("GET", "/media/raw/x.png?signature=secret")]
    assert len(fallback.calls) == 1
    assert fallback.calls[0] == {
        "url": url,
        "vm_id": vm_id,
        "destination_dir": files_dir,
        "max_bytes": 100,
        "timeout_s": 2.0,
    }
    assert [path.name for path in files_dir.iterdir()] == [result.path.name]
    await client.close()


@pytest.mark.asyncio
async def test_dual_tunnel_media_failure_preserves_both_backend_errors(
    tmp_path: Path,
) -> None:
    vm_id = "vm-uuid"
    primary = FakeSession([b"denied"], stream_status=403)
    fallback = FakeTunnelFallback(
        error=MuseWebCookieError("cookies expired"),
    )
    client = attached_tunnel_client(
        tmp_path,
        primary,
        vm_id=vm_id,
        media_fallback=fallback,
    )
    files_dir = tmp_path / "files"
    with pytest.raises(MuseTunnelMediaError) as raised:
        await client.download_tunnel_media(
            f"https://{vm_id}.metaaivm.com/media/raw/x.png?signature=secret",
            destination_dir=files_dir,
            max_bytes=100,
        )
    error = raised.value
    assert error.status == 403
    assert error.primary_status == 403
    assert error.fallback_status is None
    assert error.primary_error == "MuseTunnelMediaError"
    assert error.fallback_error == "MuseWebCookieError"
    assert "secret" not in str(error)
    assert list(files_dir.iterdir()) == []
    await client.close()


@pytest.mark.asyncio
async def test_media_fallback_start_failure_and_health_do_not_affect_primary(
    tmp_path: Path,
) -> None:
    fallback = FakeTunnelFallback(
        start_error=RuntimeError("cookie backend unavailable"),
        health={
            "muse_backend": "web",
            "muse_backend_degraded": True,
            "muse_auth_state": "expired",
            "muse_web_last_keepalive_at": 10.0,
            "muse_web_retry_delay_s": 60.0,
        },
    )
    client = attached_tunnel_client(
        tmp_path,
        FakeSession([b"primary"]),
        media_fallback=fallback,
    )
    await client._ensure_media_fallback_started()
    assert fallback.start_calls == 1
    health = client.health()
    assert health["muse_backend"] == "gadget"
    assert health["muse_backend_degraded"] is False
    assert health["muse_media_fallback"] == "web"
    assert health["muse_media_fallback_degraded"] is True
    assert health["muse_media_fallback_auth_state"] == "expired"
    assert health["muse_media_fallback_retry_delay_s"] == 60.0
    await client.close()


@pytest.mark.asyncio
async def test_muse_send_is_attempted_once_even_when_outcome_is_uncertain(tmp_path: Path) -> None:
    fake_session = FakeSession(request_error=True)
    loaded = credentials(tmp_path)
    client = MuseClient(
        credentials_dir=tmp_path,
        session_id="session-fixed",
        session_factory=lambda creds, vm: fake_session,
    )
    client._session = fake_session
    client._credentials = loaded
    client._connected.set()
    client.connected = True
    with pytest.raises(MuseSendUncertain):
        await client.send_message("hello")
    assert fake_session.request_calls == 1


@pytest.mark.asyncio
async def test_muse_send_builds_chat_stream_request_and_ack(tmp_path: Path) -> None:
    fake_session = FakeSession()
    loaded = credentials(tmp_path)
    client = MuseClient(
        credentials_dir=tmp_path,
        session_id="session-fixed",
        session_factory=lambda creds, vm: fake_session,
    )
    client._session = fake_session
    client._credentials = loaded
    client._connected.set()
    ack = await client.send_message(
        "look",
        [MuseImage(b"jpeg", "image/jpeg", "photo.jpg")],
    )
    assert ack.message_id == "ack-1"
    assert fake_session.request_args[0][0] == "POST"
    assert fake_session.request_args[0][1] == "/chat/stream"
    payload = json.loads(fake_session.request_args[0][2])
    assert payload["session_id"] == "session-fixed"
    assert payload["device_id"] == "gadget-abcdef"
    assert payload["items"][0] == {"type": "text", "text": "look"}
    assert payload["items"][1]["filename"] == "photo.jpg"
    assert ack.channel == "gadget"
    other = await client.send_message_to_session(
        "another-explicit-session",
        "direct",
    )
    assert other.session_id == "another-explicit-session"
    assert other.channel == "gadget"
    other_payload = json.loads(fake_session.request_args[1][2])
    assert other_payload["session_id"] == "another-explicit-session"
    with pytest.raises(MuseValidationError):
        await client.send_message("wrong", session_id="another-session")


@pytest.mark.asyncio
async def test_muse_subscription_requests_fixed_session(tmp_path: Path) -> None:
    line = (
        json.dumps(
            {
                "type": "event",
                "event": "agent.status",
                "seq": 1,
                "payload": {"session_id": "session-fixed"},
            }
        ).encode()
        + b"\n"
    )
    fake_session = FakeSession([line], [])

    class FakeAccount:
        credentials = credentials(tmp_path)

        async def list_vms(self) -> List[MuseVM]:
            return [MuseVM("vm", "vm", "wss://vm.example", "token", True)]

        async def close(self) -> None:
            return None

    client = MuseClient(
        credentials_dir=tmp_path,
        session_id="session-fixed",
        account_factory=lambda: FakeAccount(),
        session_factory=lambda creds, vm: fake_session,
        sleep=lambda delay: _never(),
    )
    iterator = client.events()
    event = await iterator.__anext__()
    assert event["event"] == "agent.status"
    assert fake_session.stream_args[0][0] == "POST"
    assert fake_session.stream_args[0][1] == "/chat/subscribe"
    assert json.loads(fake_session.stream_args[0][2])["session_id"] == "session-fixed"
    client.stop()
    await iterator.aclose()


async def _never() -> None:
    await asyncio.Event().wait()


@pytest.mark.asyncio
async def test_failed_handshake_closes_background_session(tmp_path: Path) -> None:
    class FailingSession:
        def __init__(self) -> None:
            self.stopped = False

        async def run(self, stop: asyncio.Event) -> str:
            try:
                await stop.wait()
                return "stopped"
            finally:
                self.stopped = True

        async def wait_transport_ready(self, timeout: float = 20.0) -> None:
            raise ConnectionError("fixture handshake failed")

    failing = FailingSession()

    class FakeAccount:
        credentials = credentials(tmp_path)

        async def list_vms(self) -> List[MuseVM]:
            return [MuseVM("vm", "vm", "wss://vm.example", "token", True)]

    client = MuseClient(
        credentials_dir=tmp_path,
        session_id="session-fixed",
        account_factory=lambda: FakeAccount(),
        session_factory=lambda creds, vm: failing,
    )
    with pytest.raises(ConnectionError):
        await client._connect_once()
    assert failing.stopped is True


@pytest.mark.asyncio
async def test_events_reconnect_uses_2_4_8_backoff(tmp_path: Path) -> None:
    line = (
        json.dumps(
            {
                "type": "event",
                "event": "message.assistant",
                "seq": 1,
                "payload": {"message_id": "m1"},
            }
        ).encode()
        + b"\n"
    )
    sessions = [FakeSession([line]), FakeSession([line]), FakeSession([])]
    delays: List[float] = []
    received: List[str] = []

    class FakeAccount:
        credentials = credentials(tmp_path)

        async def list_vms(self) -> List[MuseVM]:
            return [MuseVM("vm", "vm", "wss://vm.example", "token", True)]

        async def close(self) -> None:
            return None

    client = MuseClient(
        credentials_dir=tmp_path,
        session_id="session-fixed",
        account_factory=lambda: FakeAccount(),
        session_factory=lambda creds, vm: sessions.pop(0),
        sleep=lambda delay: _record_delay(delay, delays),
        clock=lambda: 0.0,
    )

    async def _record_delay(delay: float, target: List[float]) -> None:
        target.append(delay)
        if len(target) >= 2:
            client.stop()

    iterator = client.events()
    try:
        async for event in iterator:
            received.append(event["event"])
    finally:
        await iterator.aclose()
    assert received == ["message.assistant", "message.assistant"]
    assert delays[:2] == [2.0, 4.0]
    health = client.health()
    assert health["muse_last_failure_stage"] == "subscribe"
    assert health["muse_last_failure_status"] is None
    assert health["muse_next_retry_s"] == 4.0


@pytest.mark.asyncio
async def test_account_wake_vm_uses_official_endpoint_and_headers(
    tmp_path: Path,
) -> None:
    write_credentials(tmp_path)
    calls: List[Dict[str, Any]] = []
    responses = [
        httpx.Response(429, headers={"Retry-After": "45"}),
        httpx.Response(200, json={"status": "wake_requested"}),
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(
            {
                "method": request.method,
                "path": request.url.path,
                "authorization": request.headers.get("authorization"),
                "api_version": request.headers.get("x-api-version"),
                "body": json.loads(request.content),
            }
        )
        return responses.pop(0)

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    account = MuseAccount(
        tmp_path,
        client=http_client,
        credentials=load_credentials(tmp_path),
        clock=lambda: 1000.0,
    )
    limited = await account.wake_vm("vm-example")
    accepted = await account.wake_vm("vm-example")
    assert limited.status == 429
    assert limited.retry_after_s == 45.0
    assert accepted.status == 200
    assert calls == [
        {
            "method": "POST",
            "path": "/vm/wake",
            "authorization": "Bearer access-old",
            "api_version": "1.0.0",
            "body": {"vm_id": "vm-example"},
        },
        {
            "method": "POST",
            "path": "/vm/wake",
            "authorization": "Bearer access-old",
            "api_version": "1.0.0",
            "body": {"vm_id": "vm-example"},
        },
    ]
    await http_client.aclose()


class _UnreachableSession:
    def __init__(self, outcome: str = "unreachable") -> None:
        self.outcome = outcome

    async def run(self, stop: asyncio.Event) -> str:
        return self.outcome

    async def wait_transport_ready(self, timeout: float = 20.0) -> None:
        await asyncio.Event().wait()


class _WakeTestBackend(MuseBackend):
    name = "gadget"
    app_id = "musegadget"
    supports_wake = True
    device_id = "gadget-abcdef"
    preferred_vm_id = None

    def __init__(self, *, vm_state: str = "suspended") -> None:
        self.vm_state = vm_state
        self.wake_calls: List[str] = []
        self.wake_called = asyncio.Event()

    async def list_vms(self) -> List[MuseVM]:
        return [
            MuseVM(
                "11111111-2222-4333-8444-555555555555",
                "sample",
                "wss://sample.invalid",
                "vm-secret-token",
                True,
                state=self.vm_state,
            )
        ]

    async def create_session(self, vm: MuseVM) -> _UnreachableSession:
        return _UnreachableSession()

    async def wake_vm(self, vm: MuseVM) -> MuseWakeResult:
        self.wake_calls.append(vm.vm_id)
        self.wake_called.set()
        return MuseWakeResult(status=200)

    def transport_host(self) -> str:
        return "hatch.metaaivm.com"


async def _wait_wake_tasks(client: MuseClient) -> None:
    for _ in range(50):
        tasks = list(client._wake_tasks)
        if not tasks:
            return
        await asyncio.gather(*tasks, return_exceptions=True)
    raise AssertionError("wake task did not finish")


@pytest.mark.asyncio
async def test_gadget_unreachable_wakes_once_and_logs_structured_fields(
    tmp_path: Path,
) -> None:
    backend = _WakeTestBackend()
    now = [0.0]
    client = MuseClient(
        credentials_dir=tmp_path,
        session_id="session-fixed",
        backend=backend,
        clock=lambda: now[0],
        wake_jitter=lambda: 0.0,
    )
    vm_id = "11111111-2222-4333-8444-555555555555"
    with _capture_logs() as logs:
        with pytest.raises(ConnectionError):
            await client._connect_once()
        await asyncio.wait_for(backend.wake_called.wait(), 1.0)
        await _wait_wake_tasks(client)
        assert backend.wake_calls == [vm_id]

        with pytest.raises(ConnectionError):
            await client._connect_once()
        await asyncio.sleep(0)
        assert backend.wake_calls == [vm_id]

        now[0] = 31.0
        with pytest.raises(ConnectionError):
            await client._connect_once()
        await _wait_wake_tasks(client)
        assert backend.wake_calls == [vm_id, vm_id]

    text = "\n".join(logs)
    assert "Muse transport startup failed" in text
    assert "backend=gadget, phase=websocket_upgrade" in text
    assert "host=hatch.metaaivm.com, path=/v1/noise" in text
    assert "status=unknown, outcome=unreachable" in text
    assert "elapsed_ms=" in text
    assert "discovery_age_ms=" in text
    assert "vm_state=suspended" in text
    assert "id_prefix=11111111..." in text
    assert "wake=scheduled" in text
    assert "Muse VM wake requested" in text
    assert vm_id not in text
    assert "vm-secret-token" not in text
    await client.close()


@pytest.mark.asyncio
async def test_gadget_auth_failure_does_not_wake_vm(
    tmp_path: Path,
) -> None:
    backend = _WakeTestBackend()

    async def auth_rejected(vm: MuseVM) -> _UnreachableSession:
        return _UnreachableSession("auth_rejected")

    backend.create_session = auth_rejected  # type: ignore[method-assign]
    client = MuseClient(
        credentials_dir=tmp_path,
        session_id="session-fixed",
        backend=backend,
        clock=lambda: 0.0,
        wake_jitter=lambda: 0.0,
    )
    with _capture_logs() as logs:
        with pytest.raises(ConnectionError):
            await client._connect_once()
    assert backend.wake_calls == []
    text = "\n".join(logs)
    assert "outcome=auth_rejected" in text
    assert "wake=not_eligible" in text
    await client.close()


@pytest.mark.asyncio
async def test_vm_discovery_is_refreshed_for_every_reconnect(
    tmp_path: Path,
) -> None:
    created: List[str] = []
    sleeps: List[float] = []

    class RefreshingBackend(MuseBackend):
        name = "gadget"

        def __init__(self) -> None:
            self.list_calls = 0

        async def list_vms(self) -> List[MuseVM]:
            self.list_calls += 1
            return [
                MuseVM(
                    f"vm-sample-{self.list_calls}",
                    "sample",
                    "wss://sample.invalid",
                    "vm-secret-token",
                    True,
                )
            ]

        async def create_session(self, vm: MuseVM) -> _UnreachableSession:
            created.append(vm.vm_id)
            return _UnreachableSession()

    backend = RefreshingBackend()
    client = MuseClient(
        credentials_dir=tmp_path,
        session_id="session-fixed",
        backend=backend,
        clock=lambda: 0.0,
    )

    async def record_sleep(delay: float) -> None:
        sleeps.append(delay)
        if len(sleeps) >= 2:
            client.stop()

    client._sleep = record_sleep
    iterator = client.events()
    try:
        async for _ in iterator:
            pass
    finally:
        await iterator.aclose()
    assert backend.list_calls == 2
    assert created == ["vm-sample-1", "vm-sample-2"]
    assert sleeps[:2] == [2.0, 4.0]
    await client.close()


def test_pinned_official_noise_provider_handshake() -> None:
    from musegadget.noise import NoiseXXInitiator, NoiseXXResponder

    initiator = NoiseXXInitiator()
    responder = NoiseXXResponder()
    initiator.initialize()
    responder.initialize()
    message_one = initiator.write_message1()
    message_two = responder.read_message1_and_write_message2(message_one)
    initiator.read_message2(message_two)
    message_three = initiator.write_message3()
    responder.read_message3(message_three)
    initiator_send, initiator_receive = initiator.split()
    responder_send, responder_receive = responder.split()
    encrypted = initiator_send.encrypt_with_ad(b"", b"fixture")
    assert responder_receive.decrypt_with_ad(b"", encrypted) == b"fixture"
    reverse = responder_send.encrypt_with_ad(b"", b"reply")
    assert initiator_receive.decrypt_with_ad(b"", reverse) == b"reply"

