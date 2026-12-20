from __future__ import annotations

import asyncio
import base64
import contextlib
import hashlib
import json
import logging
import time
from pathlib import Path
from typing import Any, Dict, List

import httpx
import pytest

from wechat_muse_bridge.ilink_client import (
    ContextTokenError,
    IlinkError,
    WechatAuthError,
    IlinkApi,
    IlinkClient,
    IlinkPoller,
    PollFetch,
    IlinkSession,
    MediaError,
    aes_ecb_decrypt,
    aes_ecb_encrypt,
    encode_media_key,
    login_with_qr,
    parse_aes_key,
    sanitize_filename,
    validate_download_url,
)
from wechat_muse_bridge.storage import (
    ContextStore,
    DurableInbox,
    InboxFull,
    SeenStore,
)

BOT_AUTH_FIXTURE = "offline-bot-auth-one"
BOT_AUTH_REFRESH_FIXTURE = "offline-bot-auth-two"


class _TimedTransport(httpx.AsyncBaseTransport):
    def __init__(
        self,
        clock: List[float],
        events: List[tuple[str, int]],
        response: httpx.Response | None = None,
        error: Exception | None = None,
    ) -> None:
        self.clock = clock
        self.events = events
        self.response = response
        self.error = error

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        trace = request.extensions["trace"]
        for event, advance_ms in self.events:
            await trace(event, {})
            self.clock[0] += advance_ms / 1000.0
        if self.error is not None:
            raise self.error
        assert self.response is not None
        return self.response


class _MessageHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__(level=logging.INFO)
        self.messages: List[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.messages.append(record.getMessage())


@contextlib.contextmanager
def _capture_ilink_logs():
    logger = logging.getLogger("wechat_muse_bridge.ilink_client")
    handler = _MessageHandler()
    previous_level = logger.level
    logger.setLevel(logging.INFO)
    logger.addHandler(handler)
    try:
        yield handler.messages
    finally:
        logger.removeHandler(handler)
        logger.setLevel(previous_level)


def test_aes_roundtrip_and_key_encodings() -> None:
    key = bytes(range(16))
    plaintext = b"hello wechat media" * 100
    ciphertext = aes_ecb_encrypt(plaintext, key)
    assert aes_ecb_decrypt(ciphertext, key) == plaintext
    assert parse_aes_key(base64.b64encode(key).decode()) == key
    assert parse_aes_key(base64.b64encode(key.hex().encode()).decode()) == key
    assert parse_aes_key(key.hex(), hex_value=True) == key
    assert encode_media_key(key) == base64.b64encode(key.hex().encode()).decode()


@pytest.mark.asyncio
async def test_ilink_api_timing_reports_stages_without_request_contents(
) -> None:
    clock = [0.0]
    events = [
        ("connection.connect_tcp.started", 30),
        ("connection.connect_tcp.complete", 0),
        ("connection.start_tls.started", 100),
        ("connection.start_tls.complete", 0),
        ("http11.send_request_headers.started", 2),
        ("http11.send_request_headers.complete", 0),
        ("http11.send_request_body.complete", 0),
        ("http11.receive_response_headers.started", 150),
        ("http11.receive_response_headers.complete", 0),
        ("http11.receive_response_body.started", 20),
        ("http11.receive_response_body.complete", 0),
    ]
    transport = _TimedTransport(
        clock,
        events,
        response=httpx.Response(200, json={"ret": 0, "message_id": "server-1"}),
    )
    http_client = httpx.AsyncClient(transport=transport)
    api = IlinkApi(
        base_url="https://ilinkai.weixin.qq.com",
        token="token-secret",
        client=http_client,
        clock=lambda: clock[0],
    )
    with _capture_ilink_logs() as messages:
        await api.send_message(
            {
                "from_user_id": "",
                "to_user_id": "owner-secret",
                "client_id": "client-secret",
                "message_type": 2,
                "message_state": 2,
                "item_list": [
                    {
                        "type": 1,
                        "text_item": {"text": "message-secret"},
                    }
                ],
            }
        )
    logs = "\n".join(messages)
    assert (
        "iLink API timing endpoint=sendmessage status=200 connection=new "
        "connect_ms=30 tls_ms=100 send_ms=2 wait_ms=150 ttfb_ms=282 "
        "read_ms=20 total_ms=302 error=none"
    ) in logs
    for secret in (
        "token-secret",
        "owner-secret",
        "client-secret",
        "message-secret",
        "ilinkai.weixin.qq.com",
    ):
        assert secret not in logs
    await http_client.aclose()


@pytest.mark.asyncio
async def test_ilink_api_timing_covers_config_typing_updates_and_reuse(
) -> None:
    clock = [0.0]
    events = [
        ("http11.send_request_headers.started", 1),
        ("http11.send_request_headers.complete", 0),
        ("http11.send_request_body.complete", 0),
        ("http11.receive_response_headers.started", 120),
        ("http11.receive_response_headers.complete", 0),
        ("http11.receive_response_body.started", 10),
        ("http11.receive_response_body.complete", 0),
    ]
    transport = _TimedTransport(
        clock,
        events,
        response=httpx.Response(
            200,
            json={
                "ret": 0,
                "typing_ticket": "typing-ticket-secret",
                "msgs": [],
                "get_updates_buf": "cursor-secret",
            },
        ),
    )
    http_client = httpx.AsyncClient(transport=transport)
    api = IlinkApi(
        base_url="https://ilinkai.weixin.qq.com",
        token="token-secret",
        client=http_client,
        clock=lambda: clock[0],
    )
    with _capture_ilink_logs() as messages:
        await api.get_config("owner-secret", "context-secret")
        await api.send_typing("owner-secret", "typing-ticket-secret", 1)
        await api.get_updates("cursor-secret")
    lines = [line for line in messages if "iLink API timing" in line]
    assert len(lines) == 3
    for endpoint in ("getconfig", "sendtyping", "getupdates"):
        line = next(item for item in lines if f"endpoint={endpoint} " in item)
        assert "status=200 connection=reused connect_ms=0 tls_ms=0" in line
        assert "send_ms=1 wait_ms=120 ttfb_ms=121 read_ms=10 total_ms=131" in line
    for secret in (
        "token-secret",
        "owner-secret",
        "context-secret",
        "typing-ticket-secret",
        "cursor-secret",
        "ilinkai.weixin.qq.com",
    ):
        assert secret not in "\n".join(messages)
    await http_client.aclose()


@pytest.mark.asyncio
async def test_ilink_api_timing_error_uses_type_only() -> None:
    clock = [0.0]
    transport = _TimedTransport(
        clock,
        [("connection.connect_tcp.started", 5)],
        error=httpx.ReadTimeout("https://secret.example/?signature=hidden"),
    )
    http_client = httpx.AsyncClient(transport=transport)
    api = IlinkApi(
        base_url="https://ilinkai.weixin.qq.com",
        client=http_client,
        clock=lambda: clock[0],
    )
    with _capture_ilink_logs() as messages:
        with pytest.raises(httpx.ReadTimeout):
            await api.send_message({"item_list": []})
    logs = "\n".join(messages)
    assert "endpoint=sendmessage status=error connection=new" in logs
    assert "total_ms=5 error=ReadTimeout" in logs
    assert "secret.example" not in logs
    assert "signature=hidden" not in logs
    await http_client.aclose()


@pytest.mark.asyncio
async def test_httpx_no_proxy_bypasses_ilink_and_api_client_forces_direct(
    monkeypatch,
) -> None:
    for name in (
        "http_proxy",
        "https_proxy",
        "all_proxy",
        "no_proxy",
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
        "NO_PROXY",
        "REQUEST_METHOD",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:3128")
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:3128")
    monkeypatch.setenv("NO_PROXY", "ilinkai.weixin.qq.com")
    ilink_url = httpx.URL("https://ilinkai.weixin.qq.com/ilink/bot/sendmessage")
    public_url = httpx.URL("https://example.com/")

    env_client = httpx.AsyncClient(trust_env=True)
    assert env_client._transport_for_url(ilink_url) is env_client._transport
    assert env_client._transport_for_url(public_url) is not env_client._transport
    await env_client.aclose()

    api = IlinkApi(base_url="https://ilinkai.weixin.qq.com")
    assert api._client._transport_for_url(ilink_url) is api._client._transport
    assert api._client._transport_for_url(public_url) is api._client._transport
    assert (
        api._media_client._transport_for_url(public_url)
        is not api._media_client._transport
    )
    await api.close()


@pytest.mark.asyncio
async def test_ilink_clients_keep_idle_connections_for_five_minutes() -> None:
    api = IlinkApi(base_url="https://ilinkai.weixin.qq.com")
    try:
        assert api._client._transport._pool._keepalive_expiry == 300.0
        assert api._media_client._transport._pool._keepalive_expiry == 300.0
    finally:
        await api.close()


@pytest.mark.asyncio
async def test_ilink_long_poll_does_not_block_sendmessage_connection() -> None:
    update_started = asyncio.Event()
    release_update = asyncio.Event()

    async def handle(
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        try:
            request_line = await reader.readline()
            if not request_line:
                return
            path = request_line.split()[1]
            while await reader.readline() not in {b"\r\n", b"\n", b""}:
                pass
            if path.endswith(b"/getupdates"):
                update_started.set()
                await release_update.wait()
                payload = b'{"ret":0,"msgs":[]}'
            else:
                payload = b'{"ret":0}'
            writer.write(
                b"HTTP/1.1 200 OK\r\n"
                b"Content-Type: application/json\r\n"
                b"Connection: close\r\n"
                + f"Content-Length: {len(payload)}\r\n\r\n".encode("ascii")
                + payload
            )
            await writer.drain()
        except ConnectionError:
            pass
        finally:
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()

    server = await asyncio.start_server(handle, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    api = IlinkApi(base_url=f"http://127.0.0.1:{port}")
    with _capture_ilink_logs() as messages:
        poll_task = asyncio.create_task(api.get_updates("cursor"))
        try:
            await asyncio.wait_for(update_started.wait(), 2.0)
            reply = await asyncio.wait_for(
                api.send_message({"item_list": []}),
                1.0,
            )
            assert reply == {"ret": 0}
            release_update.set()
            await asyncio.wait_for(poll_task, 1.0)
        finally:
            release_update.set()
            if not poll_task.done():
                poll_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await poll_task
            server.close()
            await server.wait_closed()
            await api.close()
    send_line = next(
        line
        for line in messages
        if "endpoint=sendmessage status=200" in line
    )
    assert "connection=new connect_ms=" in send_line
    assert "connect_ms=none" not in send_line
    assert "ttfb_ms=none" not in send_line
    assert "total_ms=" in send_line


def test_download_url_is_restricted_to_wechat_cdn() -> None:
    assert validate_download_url("https://novac2c.cdn.weixin.qq.com/c2c/download?x=1")
    with pytest.raises(MediaError):
        validate_download_url("http://novac2c.cdn.weixin.qq.com/c2c/download")
    with pytest.raises(MediaError):
        validate_download_url("https://127.0.0.1/download")
    with pytest.raises(MediaError):
        validate_download_url("https://evil.example/download")


def test_filename_sanitization_blocks_paths() -> None:
    assert sanitize_filename("../../secret.txt") == "secret.txt"
    assert sanitize_filename("CON.txt") == "_CON.txt"
    assert "/" not in sanitize_filename("a/b\\c.txt")
    assert sanitize_filename("..") == "file.bin"


@pytest.mark.asyncio
async def test_qr_login_redirect_and_session_save(tmp_path: Path) -> None:
    requests: List[httpx.Request] = []
    statuses = iter(
        [
            {"status": "scaned_but_redirect", "redirect_host": "wx2.example.com"},
            {
                "status": "confirmed",
                "bot_token": BOT_AUTH_FIXTURE,
                "ilink_bot_id": "bot-fixture",
                "baseurl": "https://ilink.example.com",
                "ilink_user_id": "owner@im.wechat",
            },
        ]
    )

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.url.path.endswith("/get_bot_qrcode"):
            return httpx.Response(
                200,
                json={"qrcode": "qr-id", "qrcode_img_content": "https://qr.example/scan"},
            )
        if request.url.path.endswith("/get_qrcode_status"):
            return httpx.Response(200, json=next(statuses))
        raise AssertionError("unexpected request")

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    api = IlinkApi(base_url="https://ilinkai.weixin.qq.com", client=http_client)
    rendered: List[str] = []

    async def render(content: str) -> None:
        rendered.append(content)

    async def no_sleep(_: float) -> None:
        return None

    session = await login_with_qr(
        api=api,
        state_dir=tmp_path,
        render_qr=render,
        sleep=no_sleep,
    )
    assert session.bot_id == "bot-fixture"
    assert session.suggested_owner_id == "owner@im.wechat"
    assert rendered == ["https://qr.example/scan"]
    assert requests[0].method == "POST"
    assert requests[0].headers["iLink-App-Id"] == "bot"
    assert requests[1].url.host == "ilinkai.weixin.qq.com"
    assert requests[2].url.host == "wx2.example.com"
    assert len(requests) == 3
    saved = json.loads((tmp_path / "wechat" / "session.json").read_text())
    assert saved["bot_token"] == BOT_AUTH_FIXTURE
    await http_client.aclose()


@pytest.mark.asyncio
async def test_qr_login_refreshes_three_times(tmp_path: Path) -> None:
    qr_count = 0
    statuses = iter(
        [
            {"status": "expired"},
            {"status": "expired"},
            {"status": "expired"},
            {
                "status": "confirmed",
                "bot_token": BOT_AUTH_REFRESH_FIXTURE,
                "ilink_bot_id": "bot-after-refresh",
                "baseurl": "https://ilinkai.weixin.qq.com",
            },
        ]
    )

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal qr_count
        if request.url.path.endswith("/get_bot_qrcode"):
            qr_count += 1
            return httpx.Response(
                200,
                json={
                    "qrcode": f"qr-{qr_count}",
                    "qrcode_img_content": f"https://qr.example/{qr_count}",
                },
            )
        return httpx.Response(200, json=next(statuses))

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    api = IlinkApi(base_url="https://ilinkai.weixin.qq.com", client=http_client)

    async def no_sleep(_: float) -> None:
        return None

    session = await login_with_qr(
        api=api,
        state_dir=tmp_path,
        render_qr=lambda content: no_sleep(0),
        sleep=no_sleep,
    )
    assert session.bot_id == "bot-after-refresh"
    assert qr_count == 4
    await http_client.aclose()


@pytest.mark.asyncio
async def test_qr_poll_timeout_continues_waiting(tmp_path: Path) -> None:
    status_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal status_calls
        if request.url.path.endswith("/get_bot_qrcode"):
            return httpx.Response(
                200,
                json={"qrcode": "qr-id", "qrcode_img_content": "qr-content"},
            )
        if request.url.path.endswith("/get_qrcode_status"):
            status_calls += 1
            if status_calls == 1:
                raise httpx.ReadTimeout("poll timed out", request=request)
            return httpx.Response(
                200,
                json={
                    "status": "confirmed",
                    "bot_token": BOT_AUTH_REFRESH_FIXTURE,
                    "ilink_bot_id": "bot-id-fixture",
                    "baseurl": "https://ilinkai.weixin.qq.com",
                },
            )
        raise AssertionError("unexpected request")

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    api = IlinkApi(base_url="https://ilinkai.weixin.qq.com", client=http_client)

    async def no_render(_: str) -> None:
        return None

    async def no_sleep(_: float) -> None:
        return None

    session = await login_with_qr(
        api=api,
        state_dir=tmp_path,
        render_qr=no_render,
        sleep=no_sleep,
    )
    assert session.bot_id == "bot-id-fixture"
    assert status_calls == 2
    await http_client.aclose()


@pytest.mark.asyncio
async def test_poller_filters_whitelist_and_deduplicates(tmp_path: Path) -> None:
    messages = [
        {
            "message_id": "9007199254740993",
            "from_user_id": "owner@im.wechat",
            "message_type": 1,
            "context_token": "ctx-1",
            "item_list": [{"type": 1, "text_item": {"text": "hello"}}],
        },
        {
            "message_id": "2",
            "from_user_id": "stranger@im.wechat",
            "message_type": 1,
            "item_list": [{"type": 1, "text_item": {"text": "drop"}}],
        },
        {
            "message_id": "3",
            "from_user_id": "owner@im.wechat",
            "message_type": 1,
            "group_id": "group",
            "item_list": [{"type": 1, "text_item": {"text": "group"}}],
        },
    ]
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        body = json.loads(request.content)
        if calls == 1:
            assert body["get_updates_buf"] == ""
            return httpx.Response(
                200,
                json={"ret": 0, "msgs": messages, "get_updates_buf": "cursor-1"},
            )
        assert body["get_updates_buf"] == "cursor-1"
        return httpx.Response(
            200,
            json={"ret": 0, "msgs": [messages[0]], "get_updates_buf": "cursor-2"},
        )

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    session = IlinkSession("fixture", "bot", "https://ilink.example.com")
    contexts = ContextStore(tmp_path / "wechat" / "contexts.json")
    client = IlinkClient.from_session(
        session=session,
        state_dir=tmp_path,
        cdn_base_url="https://novac2c.cdn.weixin.qq.com/c2c",
        client=http_client,
        max_outbound_file_bytes=1024,
    )
    inbox = DurableInbox(tmp_path / "queue")
    seen = SeenStore(tmp_path / "wechat" / "seen.json")
    poller = IlinkPoller(
        client=client,
        wechat_dir=tmp_path / "wechat",
        inbox=inbox,
        seen=seen,
        contexts=contexts,
    )
    owners = frozenset({"owner@im.wechat"})
    first = await poller.poll_once(owners)
    assert [entry["id"] for entry in first.queued] == ["9007199254740993"]
    assert isinstance(first.poll_returned_at, float)
    assert first.dropped_unlisted == 1
    assert first.dropped_group == 1
    assert contexts.context_token("owner@im.wechat") == "ctx-1"
    assert json.loads((tmp_path / "wechat" / "poll.json").read_text())["get_updates_buf"] == "cursor-1"
    second = await poller.poll_once(owners)
    assert second.queued == []
    assert second.dropped_duplicate == 1
    assert json.loads((tmp_path / "wechat" / "poll.json").read_text())["get_updates_buf"] == "cursor-2"
    await http_client.aclose()


def test_poller_builds_deterministic_fallback_id_when_server_id_is_missing(
    tmp_path: Path,
) -> None:
    class UnusedClient:
        pass

    message = {
        "from_user_id": "owner",
        "message_type": 1,
        "create_time": 120,
        "item_list": [{"type": 1, "text_item": {"text": "hello"}}],
    }
    contexts = ContextStore(tmp_path / "wechat" / "contexts.json")
    inbox = DurableInbox(tmp_path / "queue")
    poller = IlinkPoller(
        client=UnusedClient(),  # type: ignore[arg-type]
        wechat_dir=tmp_path / "wechat",
        inbox=inbox,
        seen=SeenStore(tmp_path / "wechat" / "seen.json"),
        contexts=contexts,
    )
    first = poller.process_fetch(
        PollFetch([message], "cursor-1", time.monotonic()),
        frozenset({"owner"}),
    )
    assert len(first.queued) == 1
    fallback_id = first.queued[0]["id"]
    assert fallback_id.startswith("fallback-")
    pending = inbox.list_pending()
    assert pending[0]["id"] == fallback_id
    assert pending[0]["message"]["message_id"] == fallback_id

    replay = poller.process_fetch(
        PollFetch([message], "cursor-2", time.monotonic()),
        frozenset({"owner"}),
    )
    assert replay.queued == []
    assert replay.dropped_duplicate == 1

    later = dict(message, create_time=181)
    different_window = poller.process_fetch(
        PollFetch([later], "cursor-3", time.monotonic()),
        frozenset({"owner"}),
    )
    assert len(different_window.queued) == 1
    assert different_window.queued[0]["id"] != fallback_id


@pytest.mark.asyncio
async def test_poller_allows_one_inflight_fetch_and_commits_cursor_after_queue(
    tmp_path: Path,
) -> None:
    started = asyncio.Event()
    release = asyncio.Event()
    calls: List[str] = []

    class BlockingApi:
        async def get_updates(self, cursor: str) -> Dict[str, Any]:
            calls.append(cursor)
            started.set()
            await release.wait()
            return {
                "ret": 0,
                "msgs": [
                    {
                        "message_id": "m-pipeline-1",
                        "from_user_id": "owner",
                        "message_type": 1,
                        "context_token": "ctx-fixture",
                        "item_list": [
                            {"type": 1, "text_item": {"text": "hello"}}
                        ],
                    }
                ],
                "get_updates_buf": "cursor-1",
            }

    class FakeClient:
        api = BlockingApi()

    contexts = ContextStore(tmp_path / "wechat" / "contexts.json")
    inbox = DurableInbox(tmp_path / "queue")
    poller = IlinkPoller(
        client=FakeClient(),  # type: ignore[arg-type]
        wechat_dir=tmp_path / "wechat",
        inbox=inbox,
        seen=SeenStore(tmp_path / "wechat" / "seen.json"),
        contexts=contexts,
    )
    first = asyncio.create_task(poller.fetch_once())
    await asyncio.wait_for(started.wait(), timeout=1.0)
    with pytest.raises(IlinkError, match="concurrent getupdates"):
        await poller.fetch_once()
    assert calls == [""]

    release.set()
    fetched = await first
    assert poller.cursor == "cursor-1"
    assert not poller.poll_path.exists()

    notified: List[str] = []
    committed = poller.process_fetch(
        fetched,
        frozenset({"owner"}),
        on_queued=lambda entry: notified.append(str(entry["id"])),
    )
    assert notified == ["m-pipeline-1"]
    assert committed.queued == [
        {
            "id": "m-pipeline-1",
            "owner_id": "owner",
            "context_token": "ctx-fixture",
        }
    ]
    assert [item["id"] for item in inbox.list_pending()] == ["m-pipeline-1"]
    assert (
        json.loads(poller.poll_path.read_text(encoding="utf-8"))["get_updates_buf"]
        == "cursor-1"
    )


@pytest.mark.asyncio
async def test_poller_cursor_rollback_after_commit_failure_does_not_duplicate(
    tmp_path: Path,
    monkeypatch,
) -> None:
    class FakeApi:
        async def get_updates(self, cursor: str) -> Dict[str, Any]:
            assert cursor == ""
            return {
                "ret": 0,
                "msgs": [
                    {
                        "message_id": "m-cursor-retry",
                        "from_user_id": "owner",
                        "message_type": 1,
                        "item_list": [
                            {"type": 1, "text_item": {"text": "hello"}}
                        ],
                    }
                ],
                "get_updates_buf": "cursor-1",
            }

    class FakeClient:
        api = FakeApi()

    inbox = DurableInbox(tmp_path / "queue")
    poller = IlinkPoller(
        client=FakeClient(),  # type: ignore[arg-type]
        wechat_dir=tmp_path / "wechat",
        inbox=inbox,
        seen=SeenStore(tmp_path / "wechat" / "seen.json"),
        contexts=ContextStore(tmp_path / "wechat" / "contexts.json"),
    )
    fetched = await poller.fetch_once()
    original_save = poller._save_cursor
    save_calls = 0

    def fail_first_save(cursor: str | None = None) -> None:
        nonlocal save_calls
        save_calls += 1
        if save_calls == 1:
            raise OSError("fixture disk failure")
        original_save(cursor)

    monkeypatch.setattr(poller, "_save_cursor", fail_first_save)
    with pytest.raises(OSError):
        poller.process_fetch(fetched, frozenset({"owner"}))
    assert [item["id"] for item in inbox.list_pending()] == ["m-cursor-retry"]
    assert not poller.poll_path.exists()

    poller.rollback_uncommitted_cursor()
    assert poller.cursor == ""
    retried = poller.process_fetch(fetched, frozenset({"owner"}))
    assert retried.dropped_duplicate == 1
    assert retried.queued == []
    assert [item["id"] for item in inbox.list_pending()] == ["m-cursor-retry"]
    assert (
        json.loads(poller.poll_path.read_text(encoding="utf-8"))["get_updates_buf"]
        == "cursor-1"
    )


def test_poller_stops_without_committing_when_durable_queue_is_full(
    tmp_path: Path,
) -> None:
    class FakeClient:
        api = object()

    inbox = DurableInbox(tmp_path / "queue", max_pending=1)
    inbox.enqueue({"message_id": "occupied"}, "owner")
    seen = SeenStore(tmp_path / "wechat" / "seen.json")
    poller = IlinkPoller(
        client=FakeClient(),  # type: ignore[arg-type]
        wechat_dir=tmp_path / "wechat",
        inbox=inbox,
        seen=seen,
        contexts=ContextStore(tmp_path / "wechat" / "contexts.json"),
    )
    fetched = PollFetch(
        [
            {
                "message_id": "waiting-for-capacity",
                "from_user_id": "owner",
                "message_type": 1,
                "item_list": [{"type": 1, "text_item": {"text": "keep me"}}],
            }
        ],
        "cursor-after-capacity",
        time.monotonic(),
    )
    assert poller.has_capacity_for_fetch(fetched) is False

    with pytest.raises(InboxFull):
        poller.process_fetch(fetched, frozenset({"owner"}))
    assert [item["id"] for item in inbox.list_pending()] == ["occupied"]
    assert "waiting-for-capacity" not in seen
    assert not poller.poll_path.exists()

    inbox.mark_sent("occupied")
    assert poller.has_capacity_for_fetch(fetched) is True
    committed = poller.process_fetch(fetched, frozenset({"owner"}))
    assert [item["id"] for item in committed.queued] == ["waiting-for-capacity"]
    assert [item["id"] for item in inbox.list_pending()] == [
        "waiting-for-capacity"
    ]
    assert (
        json.loads(poller.poll_path.read_text(encoding="utf-8"))["get_updates_buf"]
        == "cursor-after-capacity"
    )


@pytest.mark.asyncio
async def test_send_text_requires_context_when_proactive(tmp_path: Path) -> None:
    captured: List[Dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/sendmessage"):
            captured.append(json.loads(request.content))
            return httpx.Response(200, json={"ret": 0, "message_id": 123})
        raise AssertionError("unexpected request")

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    session = IlinkSession("fixture", "bot", "https://ilink.example.com")
    client = IlinkClient.from_session(
        session=session,
        state_dir=tmp_path,
        cdn_base_url="https://novac2c.cdn.weixin.qq.com/c2c",
        client=http_client,
    )
    with pytest.raises(ContextTokenError):
        await client.send_text("owner", "hello", require_context=True)
    result = await client.send_text("owner", "hello", context_token="ctx", require_context=True)
    assert result.server_message_id == "123"
    assert captured[0]["msg"]["context_token"] == "ctx"
    assert captured[0]["msg"]["item_list"][0]["text_item"]["text"] == "hello"
    await http_client.aclose()


@pytest.mark.asyncio
async def test_send_text_maps_api_rejection_to_context_error(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"ret": -7, "errmsg": "token rejected"})

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    session = IlinkSession("fixture", "bot", "https://ilink.example.com")
    client = IlinkClient.from_session(
        session=session,
        state_dir=tmp_path,
        cdn_base_url="https://novac2c.cdn.weixin.qq.com/c2c",
        client=http_client,
    )
    with pytest.raises(ContextTokenError) as rejected:
        await client.send_text("owner", "hello", context_token="expired", require_context=True)
    assert rejected.value.reason == "context_token_expired_or_rejected"
    await http_client.aclose()


@pytest.mark.asyncio
async def test_media_upload_encrypts_and_sends_file_item(tmp_path: Path) -> None:
    source = tmp_path / "audio.bin"
    plaintext = b"audio bytes sent as a file" * 10
    source.write_bytes(plaintext)
    uploaded_ciphertext: List[bytes] = []
    sent_messages: List[Dict[str, Any]] = []
    aes_key_holder: List[bytes] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/getuploadurl"):
            payload = json.loads(request.content)
            aes_key_holder.append(bytes.fromhex(payload["aeskey"]))
            return httpx.Response(
                200,
                json={
                    "ret": 0,
                    "upload_full_url": "https://upload.example.com/cdn-upload",
                },
            )
        if request.url.host == "upload.example.com":
            uploaded_ciphertext.append(request.content)
            return httpx.Response(200, headers={"x-encrypted-param": "download-param"})
        if request.url.path.endswith("/sendmessage"):
            sent_messages.append(json.loads(request.content))
            return httpx.Response(200, json={"ret": 0, "message_id": "m-server"})
        raise AssertionError("unexpected request")

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    session = IlinkSession("fixture", "bot", "https://ilink.example.com")
    client = IlinkClient.from_session(
        session=session,
        state_dir=tmp_path,
        cdn_base_url="https://novac2c.cdn.weixin.qq.com/c2c",
        client=http_client,
        max_outbound_file_bytes=1024 * 1024,
    )
    result = await client.send_media(
        "owner",
        source,
        media_kind="file",
        caption="caption",
        context_token="ctx",
        require_context=True,
    )
    assert result.client_id.startswith("wmb-")
    assert len(sent_messages) == 2
    assert sent_messages[0]["msg"]["item_list"][0]["type"] == 1
    media_item = sent_messages[1]["msg"]["item_list"][0]
    assert media_item["type"] == 4
    assert media_item["file_item"]["file_name"] == "audio.bin"
    assert media_item["file_item"]["media"]["encrypt_query_param"] == "download-param"
    assert aes_ecb_decrypt(uploaded_ciphertext[0], aes_key_holder[0]) == plaintext
    await http_client.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("filename", "expected_item_type", "expected_upload_type"),
    [
        ("photo.jpg", 2, 1),
        ("clip.mp4", 5, 2),
        ("warning.wav", 4, 3),
        ("song.mp3", 4, 3),
    ],
)
async def test_media_kinds_never_use_voice_item(
    tmp_path: Path,
    filename: str,
    expected_item_type: int,
    expected_upload_type: int,
) -> None:
    source = tmp_path / filename
    source.write_bytes(b"fixture-media")
    upload_types: List[int] = []
    sent_items: List[Dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/getuploadurl"):
            payload = json.loads(request.content)
            upload_types.append(payload["media_type"])
            return httpx.Response(
                200,
                json={"ret": 0, "upload_full_url": "https://upload.example.com/media"},
            )
        if request.url.host == "upload.example.com":
            return httpx.Response(200, headers={"x-encrypted-param": "download-param"})
        if request.url.path.endswith("/sendmessage"):
            sent_items.append(json.loads(request.content)["msg"]["item_list"][0])
            return httpx.Response(200, json={"ret": 0, "message_id": "sent"})
        raise AssertionError("unexpected request")

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    client = IlinkClient.from_session(
        session=IlinkSession("fixture", "bot", "https://ilink.example.com"),
        state_dir=tmp_path,
        cdn_base_url="https://novac2c.cdn.weixin.qq.com/c2c",
        client=http_client,
    )
    await client.send_media("owner", source, context_token="ctx")
    assert upload_types == [expected_upload_type]
    assert sent_items[0]["type"] == expected_item_type
    assert sent_items[0]["type"] != 3
    if expected_item_type == 2:
        assert "mid_size" in sent_items[0]["image_item"]
    elif expected_item_type == 5:
        assert "video_size" in sent_items[0]["video_item"]
    else:
        assert sent_items[0]["file_item"]["file_name"] == filename
    await http_client.aclose()


@pytest.mark.asyncio
async def test_download_item_decrypts_and_sanitizes_file(tmp_path: Path) -> None:
    key = bytes(range(16))
    plaintext = b"confidential fixture content"
    ciphertext = aes_ecb_encrypt(plaintext, key)
    md5 = hashlib.md5(plaintext, usedforsecurity=False).hexdigest()

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.host == "novac2c.cdn.weixin.qq.com"
        return httpx.Response(200, content=ciphertext)

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    session = IlinkSession("fixture", "bot", "https://ilink.example.com")
    client = IlinkClient.from_session(
        session=session,
        state_dir=tmp_path,
        cdn_base_url="https://novac2c.cdn.weixin.qq.com/c2c",
        client=http_client,
    )
    item = {
        "type": 4,
        "file_item": {
            "file_name": "../../report.txt",
            "len": str(len(plaintext)),
            "md5": md5,
            "media": {
                "encrypt_query_param": "enc",
                "aes_key": base64.b64encode(key.hex().encode()).decode(),
            },
        },
    }
    downloaded = await client.download_item(
        item,
        destination_dir=tmp_path / "files",
        max_bytes=1024,
    )
    assert downloaded.path.read_bytes() == plaintext
    assert downloaded.path.parent == (tmp_path / "files").resolve()
    assert "/" not in downloaded.filename
    assert downloaded.filename == "report.txt"
    assert downloaded.path.name.endswith("-report.txt")
    await http_client.aclose()


@pytest.mark.asyncio
async def test_poll_maps_expired_session_to_auth_error(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"ret": 0, "errcode": -14})

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    session = IlinkSession("fixture", "bot", "https://ilink.example.com")
    client = IlinkClient.from_session(
        session=session,
        state_dir=tmp_path,
        cdn_base_url="https://novac2c.cdn.weixin.qq.com/c2c",
        client=http_client,
    )
    poller = IlinkPoller(
        client=client,
        wechat_dir=tmp_path / "wechat",
        inbox=DurableInbox(tmp_path / "queue"),
        seen=SeenStore(tmp_path / "wechat" / "seen.json"),
        contexts=ContextStore(tmp_path / "wechat" / "contexts.json"),
    )
    with pytest.raises(WechatAuthError):
        await poller.poll_once(frozenset({"owner"}))
    await http_client.aclose()


@pytest.mark.asyncio
async def test_typing_ticket_refreshes_after_server_rejection(tmp_path: Path) -> None:
    config_calls = 0
    sends: List[Dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal config_calls
        if request.url.path.endswith("/getconfig"):
            config_calls += 1
            return httpx.Response(
                200,
                json={"ret": 0, "typing_ticket": f"ticket-{config_calls}"},
            )
        if request.url.path.endswith("/sendtyping"):
            body = json.loads(request.content)
            sends.append(body)
            return httpx.Response(
                200,
                json={"ret": 1 if body["typing_ticket"] == "ticket-1" else 0},
            )
        raise AssertionError("unexpected request")

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    api = IlinkApi(
        base_url="https://ilink.example.com",
        token=BOT_AUTH_FIXTURE,
        client=http_client,
    )
    client = IlinkClient(
        api=api,
        cdn_base_url="https://novac2c.cdn.weixin.qq.com/c2c",
        context_store=ContextStore(tmp_path / "contexts.json"),
        max_outbound_file_bytes=1024,
    )
    assert await client.update_typing("owner", status=1)
    assert config_calls == 2
    assert [item["typing_ticket"] for item in sends] == ["ticket-1", "ticket-2"]
    assert await client.update_typing("owner", status=1)
    assert config_calls == 2
    assert [item["typing_ticket"] for item in sends] == [
        "ticket-1",
        "ticket-2",
        "ticket-2",
    ]
    await http_client.aclose()


@pytest.mark.asyncio
async def test_typing_ticket_cache_hit_and_expiry_refresh(tmp_path: Path) -> None:
    config_calls = 0
    sends: List[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal config_calls
        if request.url.path.endswith("/getconfig"):
            config_calls += 1
            return httpx.Response(
                200,
                json={"ret": 0, "typing_ticket": "fresh-ticket"},
            )
        if request.url.path.endswith("/sendtyping"):
            body = json.loads(request.content)
            sends.append(body["typing_ticket"])
            return httpx.Response(200, json={"ret": 0})
        raise AssertionError("unexpected request")

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    contexts = ContextStore(tmp_path / "contexts.json")
    contexts.set_typing_ticket("owner", "cached-ticket")
    client = IlinkClient(
        api=IlinkApi(
            base_url="https://ilink.example.com",
            token=BOT_AUTH_FIXTURE,
            client=http_client,
        ),
        cdn_base_url="https://novac2c.cdn.weixin.qq.com/c2c",
        context_store=contexts,
        max_outbound_file_bytes=1024,
    )

    assert await client.update_typing("owner", status=1)
    assert config_calls == 0
    assert sends == ["cached-ticket"]

    contexts.set_typing_ticket("owner", "stale-ticket", now=0)
    assert await client.update_typing("owner", status=1)
    assert config_calls == 1
    assert sends == ["cached-ticket", "fresh-ticket"]
    await http_client.aclose()


@pytest.mark.asyncio
async def test_typing_uses_sendtyping_endpoint_without_chat_message(
    tmp_path: Path,
) -> None:
    paths: List[str] = []
    bodies: List[Dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path)
        if not request.url.path.endswith("/sendtyping"):
            raise AssertionError("typing must not call sendmessage or another endpoint")
        bodies.append(json.loads(request.content))
        return httpx.Response(200, json={"ret": 0})

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    contexts = ContextStore(tmp_path / "contexts.json")
    contexts.set_typing_ticket("owner", "offline-typing-ticket")
    client = IlinkClient(
        api=IlinkApi(
            base_url="https://ilink.example.com",
            token=BOT_AUTH_FIXTURE,
            client=http_client,
        ),
        cdn_base_url="https://novac2c.cdn.weixin.qq.com/c2c",
        context_store=contexts,
        max_outbound_file_bytes=1024,
    )

    assert await client.update_typing("owner", status=1)
    assert paths == ["/ilink/bot/sendtyping"]
    assert len(bodies) == 1
    assert bodies[0]["ilink_user_id"] == "owner"
    assert bodies[0]["typing_ticket"] == "offline-typing-ticket"
    assert bodies[0]["status"] == 1
    assert "msg" not in bodies[0]
    assert "item_list" not in bodies[0]
    assert "text" not in bodies[0]
    await http_client.aclose()


@pytest.mark.asyncio
async def test_typing_refreshes_once_after_send_timeout(tmp_path: Path) -> None:
    config_calls = 0
    send_calls = 0
    tickets: List[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal config_calls, send_calls
        if request.url.path.endswith("/getconfig"):
            config_calls += 1
            return httpx.Response(
                200,
                json={"ret": 0, "typing_ticket": "same-ticket"},
            )
        if request.url.path.endswith("/sendtyping"):
            send_calls += 1
            tickets.append(json.loads(request.content)["typing_ticket"])
            if send_calls == 1:
                raise httpx.ReadTimeout("fixture timeout", request=request)
            return httpx.Response(200, json={"ret": 0})
        raise AssertionError("unexpected request")

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    client = IlinkClient(
        api=IlinkApi(
            base_url="https://ilink.example.com",
            token=BOT_AUTH_FIXTURE,
            client=http_client,
        ),
        cdn_base_url="https://novac2c.cdn.weixin.qq.com/c2c",
        context_store=ContextStore(tmp_path / "contexts.json"),
        max_outbound_file_bytes=1024,
    )

    assert await client.update_typing("owner", status=1)
    assert config_calls == 2
    assert send_calls == 2
    assert tickets == ["same-ticket", "same-ticket"]
    await http_client.aclose()


@pytest.mark.asyncio
async def test_typing_failure_warning_is_suppressed_until_success(
    tmp_path: Path,
) -> None:
    fail_send = True

    class FakeApi:
        async def get_config(
            self,
            user_id: str,
            context_token: str | None,
        ) -> Dict[str, Any]:
            del user_id, context_token
            return {"typing_ticket": "secret-typed-ticket"}

        async def send_typing(
            self,
            user_id: str,
            typing_ticket: str,
            status: int,
        ) -> None:
            del user_id, typing_ticket, status
            if fail_send:
                raise RuntimeError("fixture send failure")

    client = IlinkClient(
        api=FakeApi(),  # type: ignore[arg-type]
        cdn_base_url="https://novac2c.cdn.weixin.qq.com/c2c",
        context_store=ContextStore(tmp_path / "contexts.json"),
        max_outbound_file_bytes=1024,
    )
    with _capture_ilink_logs() as messages:
        assert await client.update_typing("owner", status=1) is False
        assert await client.update_typing("owner", status=1) is False
        assert await client.update_typing("owner", status=1) is False
        fail_send = False
        assert await client.update_typing("owner", status=1) is True
        fail_send = True
        assert await client.update_typing("owner", status=1) is False

    warnings = [line for line in messages if "typing update failed" in line]
    assert len(warnings) == 2
    combined = "\n".join(warnings)
    assert "owner" not in combined
    assert "secret-typed-ticket" not in combined


@pytest.mark.asyncio
async def test_typing_timing_logs_send_start_and_return_without_secrets(
    tmp_path: Path,
) -> None:
    events: List[str] = []

    class FakeApi:
        async def send_typing(
            self,
            user_id: str,
            typing_ticket: str,
            status: int,
        ) -> None:
            events.append(f"send:{user_id}:{status}")
            await asyncio.sleep(0.01)

    contexts = ContextStore(tmp_path / "contexts.json")
    contexts.set_typing_ticket("owner", "secret-typing-ticket")
    client = IlinkClient(
        api=FakeApi(),  # type: ignore[arg-type]
        cdn_base_url="https://novac2c.cdn.weixin.qq.com/c2c",
        context_store=contexts,
        max_outbound_file_bytes=1024,
    )
    with _capture_ilink_logs() as messages:
        assert await client.update_typing(
            "owner",
            status=1,
            timing_base=time.monotonic(),
            timing_id="timing-id-fixture",
        )
    lines = [line for line in messages if "typing timing" in line]
    assert any(
        "id=timing-id-fixture" in line and "event=typing_send_start" in line
        for line in lines
    )
    assert any(
        "id=timing-id-fixture" in line
        and "event=typing_send_return" in line
        and "outcome=ok" in line
        for line in lines
    )
    combined = "\n".join(lines)
    assert "owner" not in combined
    assert "secret-typing-ticket" not in combined
    assert events == ["send:owner:1"]


@pytest.mark.asyncio
async def test_cdn_download_redirects_only_within_approved_hosts(tmp_path: Path) -> None:
    request_count = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal request_count
        request_count += 1
        if request_count == 1:
            return httpx.Response(
                302,
                headers={
                    "location": "https://novac2c.cdn.weixin.qq.com/final?x=1",
                },
            )
        return httpx.Response(200, content=b"plain-fixture")

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    api = IlinkApi(base_url="https://ilink.example.com", client=http_client)
    target = tmp_path / "download.bin"
    size = await api.download_to_file(
        "https://novac2c.cdn.weixin.qq.com/c2c/download?encrypted_query_param=x",
        target,
        1024,
    )
    assert size == len(b"plain-fixture")
    assert target.read_bytes() == b"plain-fixture"
    assert request_count == 2

    evil_client = httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(
                302,
                headers={"location": "https://evil.example/payload"},
            )
        )
    )
    evil_api = IlinkApi(base_url="https://ilink.example.com", client=evil_client)
    with pytest.raises(MediaError):
        await evil_api.download_to_file(
            "https://novac2c.cdn.weixin.qq.com/c2c/download?encrypted_query_param=x",
            tmp_path / "blocked.bin",
            1024,
        )
    await http_client.aclose()
    await evil_client.aclose()

