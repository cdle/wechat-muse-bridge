from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
from pathlib import Path
from typing import Any, AsyncIterator, Dict, List, Optional
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest
from musegadget.noise import Header
from websockets.exceptions import InvalidProxyStatus, InvalidStatus

from wechat_muse_bridge.config import Settings
from wechat_muse_bridge.dual_client import DualMuseClient
from wechat_muse_bridge.muse_client import (
    MuseBackend,
    MuseClient,
    MuseTunnelMedia,
    MuseTunnelMediaError,
    MuseTransportFailure,
    MuseVM,
    MuseWakeResult,
)
from wechat_muse_bridge.muse_web import (
    MuseWebCookieError,
    NetscapeCookie,
    WebMediaFallback,
    WebMuseBackend,
    WebNoiseSession,
    build_web_noise_url,
    cookies_for_request,
    merge_response_cookies,
    parse_netscape_cookies,
    parse_web_vms,
    write_netscape_cookies,
)
from wechat_muse_bridge.runtime import make_muse_client

PRIMARY_VM_ID = "vm-sample-one"
SECONDARY_VM_ID = "vm-sample-two"
AUTH_FIXTURE = "fixture-auth-value"
NOTARY_FIXTURE = "fixture-notary-value"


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


def _write_cookies(
    path: Path,
    lines: List[str],
    *,
    mode: int = 0o600,
) -> None:
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    os.chmod(path, mode)


def test_netscape_cookie_parser_filters_domains_httponly_and_expiry() -> None:
    cookies = parse_netscape_cookies(
        "\n".join(
            [
                "# Netscape HTTP Cookie File",
                "# comment",
                "#HttpOnly_.muse.ai\tTRUE\t/\tTRUE\t0\tsession\tmuse-secret",
                ".muse.ai\tTRUE\t/\tTRUE\t1\texpired\tdead-secret",
                ".hatch.metaaivm.com\tTRUE\t/\tTRUE\t0\thatch\thatch-secret",
                ".muse.ai.evil.example\tTRUE\t/\tTRUE\t0\tevil\tbad-secret",
                "evilmuse.ai\tTRUE\t/\tTRUE\t0\tevil2\tbad-secret",
                ".muse.ai\tTRUE\t/\tTRUE\tnot-a-number\tbad\tignored",
                ".muse.ai\tTRUE\t/\tTRUE\t0\tcontrol\tbad\x01value",
            ]
        ),
        now=1000.0,
    )
    assert [(cookie.domain, cookie.name, cookie.http_only) for cookie in cookies] == [
        ("muse.ai", "session", True),
        ("hatch.metaaivm.com", "hatch", False),
    ]
    assert [cookie.value for cookie in cookies] == ["muse-secret", "hatch-secret"]


def test_cookie_matching_uses_request_path_and_subdomain_scope() -> None:
    cookies = [
        NetscapeCookie(
            domain="muse.ai",
            include_subdomains=True,
            path="/api/hatch",
            secure=True,
            expires=0,
            name="hatch_cookie",
            value="one",
        ),
        NetscapeCookie(
            domain="muse.ai",
            include_subdomains=False,
            path="/",
            secure=True,
            expires=0,
            name="root_cookie",
            value="two",
        ),
    ]

    assert (
        cookies_for_request(
            cookies,
            host="muse.ai",
            path="/api/session",
            now=1000.0,
        )
        == "root_cookie=two"
    )
    assert (
        cookies_for_request(
            cookies,
            host="muse.ai",
            path="/api/hatch/token",
            now=1000.0,
        )
        == "hatch_cookie=one; root_cookie=two"
    )
    assert (
        cookies_for_request(
            cookies,
            host="sub.muse.ai",
            path="/api/session",
            now=1000.0,
        )
        == ""
    )


def test_cookie_matching_deduplicates_same_name_by_longest_path() -> None:
    cookies = [
        NetscapeCookie(
            domain="muse.ai",
            include_subdomains=False,
            path="/",
            secure=True,
            expires=0,
            name="shared",
            value="root-fixture",
        ),
        NetscapeCookie(
            domain="muse.ai",
            include_subdomains=False,
            path="/api",
            secure=True,
            expires=0,
            name="shared",
            value="api-fixture",
        ),
    ]

    assert (
        cookies_for_request(
            cookies,
            host="muse.ai",
            path="/api/hatch/token",
            now=1000.0,
        )
        == "shared=api-fixture"
    )


def test_netscape_host_prefix_is_normalized_and_request_deduplicates(
    tmp_path: Path,
) -> None:
    with _capture_logs() as logs:
        cookies = parse_netscape_cookies(
            "\n".join(
                [
                    (
                        "#HttpOnly_.muse.ai\tTRUE\t/\tTRUE\t0\t"
                        "__Host-hatch_one_tap\tone-tap-secret"
                    ),
                    ".muse.ai\tTRUE\t/\tTRUE\t0\tsession\tdomain-secret",
                    "muse.ai\tFALSE\t/\tTRUE\t0\tsession\thost-secret",
                ]
            ),
            now=1000.0,
        )

    host_cookie = next(
        cookie for cookie in cookies if cookie.name == "__Host-hatch_one_tap"
    )
    assert host_cookie.domain == "muse.ai"
    assert host_cookie.include_subdomains is False
    assert host_cookie.path == "/"
    assert host_cookie.secure is True
    assert host_cookie.expires == 0
    assert (
        cookies_for_request(
            cookies,
            host="muse.ai",
            path="/api/hatch/token",
            now=1000.0,
        )
        == "__Host-hatch_one_tap=one-tap-secret; session=host-secret"
    )
    assert (
        cookies_for_request(
            cookies,
            host="sub.muse.ai",
            path="/api/session",
            now=1000.0,
        )
        == "session=domain-secret"
    )

    cookie_file = tmp_path / "cookies-muse.txt"
    write_netscape_cookies(cookie_file, cookies)
    saved = cookie_file.read_text(encoding="utf-8")
    assert (
        "#HttpOnly_muse.ai\tFALSE\t/\tTRUE\t0\t"
        "__Host-hatch_one_tap\tone-tap-secret"
    ) in saved
    assert ".muse.ai\tTRUE\t/\tTRUE\t0\t__Host-" not in saved
    text = "\n".join(logs)
    assert "__Host-hatch_one_tap" in text
    assert "one-tap-secret" not in text


def test_invalid_host_prefix_export_is_ignored_without_logging_value() -> None:
    with _capture_logs() as logs:
        cookies = parse_netscape_cookies(
            "\n".join(
                [
                    (
                        ".muse.ai\tTRUE\t/api\tTRUE\t0\t"
                        "__Host-wrong-path\twrong-path-secret"
                    ),
                    (
                        ".muse.ai\tTRUE\t/\tFALSE\t0\t"
                        "__Host-insecure\tinsecure-secret"
                    ),
                ]
            ),
            now=1000.0,
        )

    assert cookies == []
    text = "\n".join(logs)
    assert "invalid_prefix_attributes" in text
    assert "__Host-wrong-path" in text
    assert "__Host-insecure" in text
    assert "wrong-path-secret" not in text
    assert "insecure-secret" not in text


def test_host_prefix_set_cookie_with_domain_is_rejected() -> None:
    cookies = parse_netscape_cookies(
        (
            "#HttpOnly_muse.ai\tFALSE\t/\tTRUE\t0\t"
            "__Host-hatch_one_tap\tone-tap-secret"
        ),
        now=1000.0,
    )
    result = merge_response_cookies(
        cookies,
        [
            (
                "__Host-hatch_one_tap=replacement-secret; Domain=.muse.ai; "
                "Path=/; Max-Age=3600; Secure"
            ),
            (
                "__Host-hatch_one_tap=path-secret; Path=/api; "
                "Max-Age=3600; Secure"
            ),
            (
                "__Host-hatch_one_tap=; Domain=.muse.ai; "
                "Path=/; Max-Age=0; Secure"
            ),
        ],
        request_host="muse.ai",
        request_path="/api/session",
        now=1000.0,
    )

    assert list(result.cookies) == cookies
    assert result.cookies[0].value == "one-tap-secret"
    assert result.updated_keys == ()
    assert result.removed_keys == ()
    assert result.removal_headers == 0
    assert [reason for _, reason in result.rejected] == [
        "host_prefix_domain",
        "host_prefix_path",
        "host_prefix_domain",
    ]


def test_cookie_removal_is_scope_aware_and_preserves_hatch_sess() -> None:
    cookies = parse_netscape_cookies(
        "\n".join(
            [
                ".muse.ai\tTRUE\t/\tTRUE\t0\thatch_sess\tsession-secret",
                (
                    "#HttpOnly_muse.ai\tFALSE\t/\tTRUE\t0\t"
                    "__Host-hatch_one_tap\tone-tap-secret"
                ),
                ".muse.ai\tTRUE\t/\tTRUE\t0\tstale\tstale-secret",
            ]
        ),
        now=1000.0,
    )
    result = merge_response_cookies(
        cookies,
        [
            "hatch_sess=; Path=/; Max-Age=0",
            "__Host-hatch_one_tap=; Path=/; Max-Age=0; Secure",
            "stale=; Domain=.muse.ai; Path=/; Max-Age=0",
        ],
        request_host="muse.ai",
        request_path="/api/session",
        now=1000.0,
    )

    assert [cookie.name for cookie in result.cookies] == ["hatch_sess"]
    assert [key[3] for key in result.removed_keys] == [
        "__Host-hatch_one_tap",
        "stale",
    ]
    assert [key[3] for key in result.ignored_removals] == ["hatch_sess"]
    assert result.rejected == ()


def test_set_cookie_without_path_keeps_root_scope_compatibility() -> None:
    cookies = parse_netscape_cookies(
        ".muse.ai\tTRUE\t/\tTRUE\t0\thatch_sess\told-session",
        now=1000.0,
    )
    result = merge_response_cookies(
        cookies,
        [
            (
                "hatch_sess=new-session; Domain=.muse.ai; "
                "Max-Age=3600; Secure; HttpOnly"
            )
        ],
        request_host="muse.ai",
        request_path="/api/session",
        now=1000.0,
    )

    assert len(result.cookies) == 1
    assert result.cookies[0].path == "/"
    assert result.cookies[0].value == "new-session"
    assert [key[3] for key in result.updated_keys] == ["hatch_sess"]
    assert result.removed_keys == ()


def test_parse_web_vms_prefers_top_level_active_vm() -> None:
    vms = parse_web_vms(
        {
            "vm_id": "vm-active",
            "vms": [
                {"vm_id": "vm-older", "vm_name": "older"},
                {"vm_id": "vm-active", "vm_name": "active"},
            ],
        }
    )

    assert [vm.vm_id for vm in vms] == ["vm-older", "vm-active"]
    assert [vm.is_default for vm in vms] == [False, True]


@pytest.mark.asyncio
async def test_web_backend_reloads_cookies_discovers_vms_and_rotates(
    tmp_path: Path,
) -> None:
    cookie_file = tmp_path / "cookies-muse.txt"
    _write_cookies(
        cookie_file,
        [
            "#HttpOnly_.muse.ai\tTRUE\t/\tTRUE\t0\tsession\tcookie-secret",
            ".hatch.metaaivm.com\tTRUE\t/\tTRUE\t0\thatch_cookie\thatch-secret",
        ],
        mode=0o644,
    )
    seen_requests: List[Dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_requests.append(
            {
                "path": request.url.path,
                "cookie": request.headers.get("cookie", ""),
            }
        )
        return httpx.Response(
            200,
            headers=[
                (
                    "set-cookie",
                    "rotated=rotated-secret; Domain=.muse.ai; Path=/; "
                    "Max-Age=3600; Secure; HttpOnly",
                ),
                (
                    "set-cookie",
                    "session=; Domain=.muse.ai; Path=/; Max-Age=0",
                ),
                ("content-type", "application/json"),
            ],
            json={
                "vm_id": PRIMARY_VM_ID,
                "vms": [
                    {
                        "vm_id": PRIMARY_VM_ID,
                        "vm_name": "active",
                        "endpoint_url": "https://vm-active.metaaivm.com/ws",
                    },
                    {
                        "vm_id": SECONDARY_VM_ID,
                        "vm_name": "other",
                    },
                ],
            },
        )

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    backend = WebMuseBackend(
        cookie_file=cookie_file,
        keepalive_s=0,
        client=http_client,
        clock=lambda: 1000.0,
    )
    with _capture_logs() as logs:
        backend._warn_if_broad_permissions(0o644)
        vms = await backend.list_vms()

    assert [vm.vm_id for vm in vms] == [
        PRIMARY_VM_ID,
        SECONDARY_VM_ID,
    ]
    assert vms[0].name == "active"
    assert seen_requests[0]["path"] == "/api/session"
    assert "session=cookie-secret" in seen_requests[0]["cookie"]
    assert "hatch_cookie" not in seen_requests[0]["cookie"]
    saved = cookie_file.read_text(encoding="utf-8")
    assert "rotated\trotated-secret" in saved
    assert "#HttpOnly_" in saved
    assert "hatch_cookie\thatch-secret" in saved
    assert "cookie-secret" not in saved
    assert cookie_file.stat().st_mode & 0o077 == 0
    text = "\n".join(logs)
    assert "permissions are broader than 0600" in text
    assert (
        "cookies rotated (updated=1, removed=1); "
        "updated_names=rotated removed_names=session"
    ) in text
    for secret in (
        "cookie-secret",
        "rotated-secret",
        "hatch-secret",
        PRIMARY_VM_ID,
        SECONDARY_VM_ID,
    ):
        assert secret not in text
    assert "rotated-secret" not in json.dumps(backend.health())
    await http_client.aclose()


@pytest.mark.asyncio
async def test_web_backend_fetches_noise_token_and_uses_hatch_web_identity(
    tmp_path: Path,
) -> None:
    cookie_file = tmp_path / "cookies-muse.txt"
    _write_cookies(
        cookie_file,
        ["#HttpOnly_.muse.ai\tTRUE\t/\tTRUE\t0\tsession\tcookie-secret"],
    )
    calls: List[Dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(
            {
                "path": request.url.path,
                "body": json.loads(request.content) if request.content else None,
            }
        )
        if request.url.path == "/api/session":
            return httpx.Response(200, json={"vm_id": PRIMARY_VM_ID})
        if request.url.path == "/api/hatch/token":
            return httpx.Response(
                200,
                json={
                    "token": AUTH_FIXTURE,
                    "notary_token": NOTARY_FIXTURE,
                },
            )
        raise AssertionError("unexpected request")

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    backend = WebMuseBackend(
        cookie_file=cookie_file,
        keepalive_s=0,
        client=http_client,
        clock=lambda: 1000.0,
    )
    with _capture_logs() as logs:
        vms = await backend.list_vms()
        session = await backend.create_session(vms[0])
        second = await backend.create_session(vms[0])

    assert isinstance(session, WebNoiseSession)
    assert isinstance(second, WebNoiseSession)
    assert session._register_device is False
    assert session._device is None
    headers = {header.key.lower(): header.value for header in session._http_headers()}
    assert headers["x-app-id"] == "hatch-web"
    assert headers["accept-encoding"] == "identity"
    assert headers["accept-language"].startswith("zh-CN")
    assert "x-request-id" in headers
    assert [call["path"] for call in calls] == [
        "/api/session",
        "/api/hatch/token",
    ]
    assert calls[1] == {
        "path": "/api/hatch/token",
        "body": {
            "vmAddress": f"{PRIMARY_VM_ID}.metaaivm.com",
            "vmName": PRIMARY_VM_ID,
        },
    }
    assert [call["path"] for call in calls].count("/api/hatch/token") == 1
    backend.reset_session_credentials()
    await backend.create_session(vms[0])
    assert [call["path"] for call in calls] == [
        "/api/session",
        "/api/hatch/token",
        "/api/hatch/token",
    ]
    assert [call["path"] for call in calls].count("/api/hatch/token") == 2

    target = build_web_noise_url(
        vm_id=PRIMARY_VM_ID,
        auth_token=AUTH_FIXTURE,
        notary_token=NOTARY_FIXTURE,
        request_id="request-fixture",
    )
    parsed = urlsplit(target)
    query = parse_qs(parsed.query)
    assert parsed.hostname == "hatch.metaaivm.com"
    assert parsed.path == "/v1/noise"
    assert query == {
        "vm_id": [PRIMARY_VM_ID],
        "auth_token": [AUTH_FIXTURE],
        "notary_token": [NOTARY_FIXTURE],
        "app_id": ["hatch-web"],
        "app_version": ["2"],
        "request_id": ["request-fixture"],
    }
    empty_notary = parse_qs(
        urlsplit(
            build_web_noise_url(
                vm_id=PRIMARY_VM_ID,
                auth_token=AUTH_FIXTURE,
                notary_token="",
                request_id="request-fixture",
            )
        ).query,
        keep_blank_values=True,
    )
    assert empty_notary["notary_token"] == [""]
    text = "\n".join(logs)
    for secret in (
        "cookie-secret",
        AUTH_FIXTURE,
        NOTARY_FIXTURE,
        PRIMARY_VM_ID,
    ):
        assert secret not in text
        assert secret not in json.dumps(backend.health())
    await http_client.aclose()


@pytest.mark.asyncio
async def test_web_backend_serializes_rotating_api_requests(tmp_path: Path) -> None:
    cookie_file = tmp_path / "cookies-muse.txt"
    _write_cookies(
        cookie_file,
        [".muse.ai\tTRUE\t/\tTRUE\t0\tsession\tcookie-secret"],
    )
    active = 0
    peak = 0

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        await asyncio.sleep(0.01)
        active -= 1
        return httpx.Response(200, json={"vm_id": PRIMARY_VM_ID})

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    backend = WebMuseBackend(
        cookie_file=cookie_file,
        keepalive_s=0,
        client=http_client,
        clock=lambda: 1000.0,
    )
    await asyncio.gather(
        backend.list_vms(),
        backend.keepalive_once(),
        backend.list_vms(),
    )
    assert peak == 1
    await http_client.aclose()


@pytest.mark.asyncio
async def test_web_backend_keepalive_rotates_cookie_file_atomically(
    tmp_path: Path,
) -> None:
    cookie_file = tmp_path / "cookies-muse.txt"
    _write_cookies(
        cookie_file,
        [
            ".muse.ai\tTRUE\t/\tTRUE\t0\tsession\told-secret",
            ".muse.ai\tTRUE\t/\tTRUE\t0\tgone\tgone-secret",
            ".muse.ai\tTRUE\t/\tTRUE\t0\thatch_sess\tsession-secret",
            (
                "#HttpOnly_.muse.ai\tTRUE\t/\tTRUE\t0\t"
                "__Host-hatch_one_tap\tone-tap-secret"
            ),
            ".hatch.metaaivm.com\tTRUE\t/\tTRUE\t0\thatch_cookie\thatch-secret",
        ],
        mode=0o644,
    )
    cookie_headers: List[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        cookie_headers.append(request.headers.get("cookie", ""))
        if len(cookie_headers) == 1:
            return httpx.Response(
                200,
                headers=[
                    (
                        "set-cookie",
                        "session=rotated-secret; Domain=.muse.ai; Path=/; "
                        "Max-Age=3600; Secure; HttpOnly",
                    ),
                    (
                        "set-cookie",
                        "added=added-secret; Domain=.muse.ai; Path=/; "
                        "Max-Age=3600; Secure",
                    ),
                    (
                        "set-cookie",
                        "gone=; Domain=.muse.ai; Path=/; Max-Age=0",
                    ),
                ],
                json={"vm_id": PRIMARY_VM_ID},
            )
        return httpx.Response(200, json={"vm_id": PRIMARY_VM_ID})

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    backend = WebMuseBackend(
        cookie_file=cookie_file,
        keepalive_s=600,
        client=http_client,
        clock=lambda: 1000.0,
    )
    with _capture_logs() as logs:
        assert await backend.keepalive_once() is True
        await backend.list_vms()

    saved = cookie_file.read_text(encoding="utf-8")
    assert cookie_file.stat().st_mode & 0o077 == 0
    assert "session\trotated-secret" in saved
    assert "added\tadded-secret" in saved
    assert "old-secret" not in saved
    assert "gone-secret" not in saved
    assert "hatch_sess\tsession-secret" in saved
    assert (
        "#HttpOnly_muse.ai\tFALSE\t/\tTRUE\t0\t"
        "__Host-hatch_one_tap\tone-tap-secret"
    ) in saved
    assert "hatch_cookie\thatch-secret" in saved
    assert "#HttpOnly_.muse.ai" in saved
    assert cookie_headers[1].count("session=") == 1
    assert "session=rotated-secret" in cookie_headers[1]
    assert "old-secret" not in cookie_headers[1]
    assert "added=added-secret" in cookie_headers[1]
    assert backend.health()["muse_auth_state"] == "ok"
    assert backend.health()["muse_web_last_keepalive_at"] == 1000.0
    text = "\n".join(logs)
    for secret in (
        "old-secret",
        "gone-secret",
        "rotated-secret",
        "added-secret",
        "hatch-secret",
        "session-secret",
        "one-tap-secret",
    ):
        assert secret not in text
    assert "updated_names=session,added" in text
    assert "removed_names=gone" in text
    assert "hatch_sess" not in text.split("Muse web cookies rotated", 1)[1]
    await http_client.aclose()


@pytest.mark.asyncio
async def test_web_backend_rejected_cookies_degrade_once_with_backoff(
    tmp_path: Path,
) -> None:
    cookie_file = tmp_path / "cookies-muse.txt"
    _write_cookies(
        cookie_file,
        [".muse.ai\tTRUE\t/\tTRUE\t0\tsession\tcookie-secret"],
    )

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(401, json={"error": "expired"})

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    backend = WebMuseBackend(
        cookie_file=cookie_file,
        keepalive_s=600,
        client=http_client,
        clock=lambda: 1000.0,
    )
    with _capture_logs() as logs:
        with pytest.raises(MuseWebCookieError) as raised:
            await backend.list_vms()
        assert "cookie-secret" not in str(raised.value)
        assert await backend.keepalive_once() is False
        assert await backend.keepalive_once() is False

    health = backend.health()
    assert health["muse_backend_degraded"] is True
    assert health["muse_auth_state"] == "rejected"
    assert health["muse_web_retry_delay_s"] == 60.0
    text = "\n".join(logs)
    assert text.count("export fresh cookies from muse.ai") == 1
    assert "cookie-secret" not in text
    await http_client.aclose()


@pytest.mark.asyncio
async def test_web_backend_expired_file_fails_before_http(tmp_path: Path) -> None:
    cookie_file = tmp_path / "cookies-muse.txt"
    _write_cookies(
        cookie_file,
        [".muse.ai\tTRUE\t/\tTRUE\t1\tsession\texpired-secret"],
    )
    requested = False

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal requested
        requested = True
        return httpx.Response(500)

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    backend = WebMuseBackend(
        cookie_file=cookie_file,
        keepalive_s=0,
        client=http_client,
        clock=lambda: 1000.0,
    )
    with pytest.raises(MuseWebCookieError):
        await backend.list_vms()
    assert requested is False
    assert backend.health()["muse_auth_state"] == "expired"
    assert backend.health()["muse_backend_degraded"] is True
    await http_client.aclose()


@pytest.mark.asyncio
async def test_unknown_cookie_removal_is_logged_as_ignored_not_removed(
    tmp_path: Path,
) -> None:
    cookie_file = tmp_path / "cookies-muse.txt"
    _write_cookies(
        cookie_file,
        [".muse.ai\tTRUE\t/\tTRUE\t0\thatch_sess\tsession-secret"],
    )
    before = cookie_file.read_bytes()

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            headers=[
                (
                    "set-cookie",
                    "ghost=; Domain=.muse.ai; Path=/; Max-Age=0",
                )
            ],
            json={"vm_id": PRIMARY_VM_ID},
        )

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    backend = WebMuseBackend(
        cookie_file=cookie_file,
        keepalive_s=0,
        client=http_client,
        clock=lambda: 1000.0,
    )
    with _capture_logs() as logs:
        await backend.list_vms()

    assert cookie_file.read_bytes() == before
    text = "\n".join(logs)
    assert (
        "Muse web Set-Cookie removals ignored "
        "(names=ghost, reason=scope_not_present)"
    ) in text
    assert "cookies rotated" not in text
    assert "session-secret" not in text
    await http_client.aclose()


@pytest.mark.asyncio
async def test_host_prefix_set_cookie_with_domain_logs_only_name(
    tmp_path: Path,
) -> None:
    cookie_file = tmp_path / "cookies-muse.txt"
    _write_cookies(
        cookie_file,
        [
            (
                "#HttpOnly_muse.ai\tFALSE\t/\tTRUE\t0\t"
                "__Host-hatch_one_tap\told-one-tap-secret"
            )
        ],
    )

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            headers=[
                (
                    "set-cookie",
                    (
                        "__Host-hatch_one_tap=bad-replacement-secret; "
                        "Domain=.muse.ai; Path=/; Max-Age=3600; Secure"
                    ),
                )
            ],
            json={"vm_id": PRIMARY_VM_ID},
        )

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    backend = WebMuseBackend(
        cookie_file=cookie_file,
        keepalive_s=0,
        client=http_client,
        clock=lambda: 1000.0,
    )
    with _capture_logs() as logs:
        await backend.list_vms()

    saved = cookie_file.read_text(encoding="utf-8")
    assert "old-one-tap-secret" in saved
    assert "bad-replacement-secret" not in saved
    text = "\n".join(logs)
    assert (
        "Muse web Set-Cookie ignored "
        "(name=__Host-hatch_one_tap, reason=host_prefix_domain)"
    ) in text
    assert "old-one-tap-secret" not in text
    assert "bad-replacement-secret" not in text
    await http_client.aclose()


@pytest.mark.asyncio
async def test_hatch_token_rejection_logs_endpoint_status_and_preserves_session(
    tmp_path: Path,
) -> None:
    cookie_file = tmp_path / "cookies-muse.txt"
    _write_cookies(
        cookie_file,
        [
            ".muse.ai\tTRUE\t/\tTRUE\t0\thatch_sess\tsession-secret",
            ".muse.ai\tTRUE\t/\tTRUE\t0\thatch_vml\told-vml-secret",
            (
                "#HttpOnly_.muse.ai\tTRUE\t/\tTRUE\t0\t"
                "__Host-hatch_one_tap\tone-tap-secret"
            ),
        ],
    )
    calls: List[Dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(
            {
                "path": request.url.path,
                "headers": dict(request.headers),
                "body": json.loads(request.content) if request.content else None,
            }
        )
        if request.url.path == "/api/session":
            return httpx.Response(
                200,
                headers=[
                    (
                        "set-cookie",
                        (
                            "hatch" "_vml=rotated-vml-value; "
                            "Domain=.muse.ai; Path=/; Max-Age=3600; "
                            "Secure; HttpOnly"
                        ),
                    ),
                    (
                        "set-cookie",
                        (
                            "old_marker=; Domain=.muse.ai; "
                            "Path=/; Max-Age=0"
                        ),
                    ),
                ],
                json={"vm_id": PRIMARY_VM_ID},
            )
        if request.url.path == "/api/hatch/token":
            return httpx.Response(403, json={"error": "forbidden"})
        raise AssertionError("unexpected Muse web API path")

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    backend = WebMuseBackend(
        cookie_file=cookie_file,
        keepalive_s=0,
        client=http_client,
        clock=lambda: 1000.0,
    )
    with _capture_logs() as logs:
        vms = await backend.list_vms()
        with pytest.raises(MuseWebCookieError) as raised:
            await backend.create_session(vms[0])

    assert [call["path"] for call in calls] == [
        "/api/session",
        "/api/hatch/token",
    ]
    assert not any(
        "register" in call["path"] or "wake" in call["path"] for call in calls
    )
    token_headers = calls[1]["headers"]
    assert token_headers["user-agent"].startswith("Mozilla/5.0")
    assert token_headers["accept"] == "application/json, text/plain, */*"
    assert token_headers["accept-language"].startswith("zh-CN")
    assert token_headers["origin"] == "https://muse.ai"
    assert token_headers["referer"] == "https://muse.ai/"
    assert token_headers["sec-fetch-dest"] == "empty"
    assert token_headers["sec-fetch-mode"] == "cors"
    assert token_headers["sec-fetch-site"] == "same-origin"
    assert token_headers["content-type"] == "application/json"
    assert "x-hatch-csrf-token" not in token_headers
    assert calls[1]["body"] == {
        "vmAddress": f"{PRIMARY_VM_ID}.metaaivm.com",
        "vmName": PRIMARY_VM_ID,
    }

    saved = cookie_file.read_text(encoding="utf-8")
    assert "hatch_sess\tsession-secret" in saved
    assert "old-vml-secret" not in saved
    rotated_cookie = next(
        cookie
        for cookie in parse_netscape_cookies(saved, now=1000.0)
        if cookie.name == "hatch_vml"
    )
    assert rotated_cookie.value
    assert rotated_cookie.value != "old-vml-secret"
    assert (
        "#HttpOnly_muse.ai\tFALSE\t/\tTRUE\t0\t"
        "__Host-hatch_one_tap\tone-tap-secret"
    ) in saved

    error = raised.value
    assert error.endpoint == "/api/hatch/token"
    assert error.status == 403
    assert error.reason == "rejected"
    assert backend.health()["muse_auth_state"] == "rejected"
    text = "\n".join(logs)
    assert (
        "cookies rotated (updated=1, removed=0); "
        "updated_names=hatch_vml removed_names=- "
        "removal_headers=1 ignored_removal_names=old_marker"
    ) in text
    assert (
        "Muse web API rejected cookies "
        "(endpoint=/api/hatch/token, status=403, reason=rejected)"
    ) in text
    assert "cookies are expired or rejected" not in text
    for secret in (
        "session-secret",
        "old-vml-secret",
        rotated_cookie.value,
        "one-tap-secret",
    ):
        assert secret not in text
        assert secret not in str(error)
        assert secret not in json.dumps(dict(backend.health()))
    await http_client.aclose()


@pytest.mark.asyncio
async def test_web_token_flow_fetches_notary_only_after_token_omits_it(
    tmp_path: Path,
) -> None:
    cookie_file = tmp_path / "cookies-muse.txt"
    _write_cookies(
        cookie_file,
        [".muse.ai\tTRUE\t/\tTRUE\t0\thatch_sess\tsession-secret"],
    )
    calls: List[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        if request.url.path == "/api/session":
            return httpx.Response(200, json={"vm_id": PRIMARY_VM_ID})
        if request.url.path == "/api/hatch/token":
            return httpx.Response(200, json={"token": AUTH_FIXTURE})
        if request.url.path == "/api/hatch/noise-notary-token":
            return httpx.Response(
                200,
                json={"notaryToken": NOTARY_FIXTURE},
            )
        raise AssertionError("unexpected Muse web API path")

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    backend = WebMuseBackend(
        cookie_file=cookie_file,
        keepalive_s=0,
        client=http_client,
        clock=lambda: 1000.0,
    )
    vms = await backend.list_vms()
    session = await backend.create_session(vms[0])

    assert calls == [
        "/api/session",
        "/api/hatch/token",
        "/api/hatch/noise-notary-token",
    ]
    assert session._web_auth_token == AUTH_FIXTURE
    assert session._web_notary_token == NOTARY_FIXTURE
    assert session._register_device is False
    assert session._device is None
    await http_client.aclose()


class _TunnelStream:
    def __init__(self, chunks: List[bytes], status: int = 200) -> None:
        self._chunks = chunks
        self.status = status
        self.headers = [
            Header("Content-Type", "image/png"),
            Header("Content-Length", str(sum(len(chunk) for chunk in chunks))),
        ]

    async def __aenter__(self) -> "_TunnelStream":
        return self

    async def __aexit__(self, exc_type, exc, traceback) -> None:
        return None

    def __aiter__(self) -> AsyncIterator[bytes]:
        async def iterate() -> AsyncIterator[bytes]:
            for chunk in self._chunks:
                yield chunk

        return iterate()


class _ReplySession:
    def __init__(self) -> None:
        self.request_args: List[Any] = []
        self.request_kwargs: List[Dict[str, Any]] = []
        self.stream_args: List[Any] = []
        self.stop_event: Optional[asyncio.Event] = None
        self.stream = _TunnelStream([b"png-data"])

    async def run(self, stop: asyncio.Event) -> str:
        self.stop_event = stop
        await stop.wait()
        return "stopped"

    async def wait_transport_ready(self, timeout: float = 20.0) -> None:
        return None

    async def request(self, *args: Any, **kwargs: Any) -> Dict[str, Any]:
        self.request_args.append(args)
        self.request_kwargs.append(kwargs)
        return {
            "ok": True,
            "status": 200,
            "response": {"result": {"message_id": "ack-web"}},
        }

    def stream_http(self, *args: Any, **kwargs: Any) -> _TunnelStream:
        self.stream_args.append(args)
        return self.stream


class _FakeWebBackend(MuseBackend):
    name = "web"
    app_id = "hatch-web"
    device_id = None
    preferred_vm_id = None

    def __init__(self, session: _ReplySession) -> None:
        self.session = session

    async def list_vms(self):
        return [
            MuseVM(
                PRIMARY_VM_ID,
                "active",
                "wss://hatch.metaaivm.com/v1/noise",
                "",
                True,
            ),
            MuseVM(
                SECONDARY_VM_ID,
                "other",
                "wss://hatch.metaaivm.com/v1/noise",
                "",
                False,
            ),
        ]

    async def create_session(self, vm: MuseVM) -> _ReplySession:
        return self.session

    def health(self):
        return {
            "muse_backend": "web",
            "muse_backend_degraded": False,
            "muse_auth_state": "ok",
        }


class _FallbackWebBackend:
    name = "web"

    def __init__(
        self,
        session: _ReplySession,
        vms: List[MuseVM],
    ) -> None:
        self.session = session
        self.vms = vms
        self.start_calls = 0
        self.close_calls = 0
        self.list_calls = 0
        self.created: List[str] = []
        self.degraded = False

    async def start(self) -> None:
        self.start_calls += 1

    async def close(self) -> None:
        self.close_calls += 1

    async def list_vms(self) -> List[MuseVM]:
        self.list_calls += 1
        return list(self.vms)

    async def create_session(self, vm: MuseVM) -> _ReplySession:
        self.created.append(vm.vm_id)
        return self.session

    def health(self) -> Dict[str, Any]:
        return {
            "muse_backend": "web",
            "muse_backend_degraded": self.degraded,
            "muse_auth_state": "expired" if self.degraded else "ok",
        }


@pytest.mark.asyncio
async def test_muse_client_web_backend_selection_send_and_tunnel_media(
    tmp_path: Path,
) -> None:
    session = _ReplySession()
    backend = _FakeWebBackend(session)
    client = MuseClient(
        credentials_dir=tmp_path,
        session_id="session-fixed",
        backend=backend,
    )
    with _capture_logs() as logs:
        _, vm, local_stop, attached, task = await client._connect_once()
    assert vm.vm_id == PRIMARY_VM_ID
    assert attached is session
    assert "candidates=2" in "\n".join(logs)
    assert f"id_prefix={PRIMARY_VM_ID[:8]}..." in "\n".join(logs)
    assert PRIMARY_VM_ID not in "\n".join(logs)
    assert SECONDARY_VM_ID not in "\n".join(logs)

    client._connected.set()
    client.connected = True
    client.vm_id_current = vm.vm_id
    client.device_id_current = None
    ack = await client.send_message("hello")
    assert ack.message_id == "ack-web"
    payload = json.loads(session.request_args[0][2])
    assert "device_id" not in payload
    headers = {
        header.key.lower(): header.value
        for header in session.request_kwargs[0]["headers"]
    }
    assert headers["x-app-id"] == "hatch-web"

    destination = tmp_path / "files"
    media = await client.download_tunnel_media(
        f"https://{vm.vm_id}.metaaivm.com/media/raw/image.png?sig=secret",
        destination_dir=destination,
        max_bytes=1024,
    )
    assert isinstance(media, MuseTunnelMedia)
    assert media.path.read_bytes() == b"png-data"
    assert session.stream_args[-1] == (
        "GET",
        "/media/raw/image.png?sig=secret",
    )

    local_stop.set()
    await asyncio.wait_for(task, 1.0)


@pytest.mark.asyncio
async def test_web_media_fallback_binds_primary_vm_reuses_session_and_starts_backend(
    tmp_path: Path,
) -> None:
    session = _ReplySession()
    backend = _FallbackWebBackend(
        session,
        [
            MuseVM(
                PRIMARY_VM_ID,
                "active",
                "wss://hatch.metaaivm.com/v1/noise",
                "",
                True,
            ),
            MuseVM(
                SECONDARY_VM_ID,
                "other",
                "wss://hatch.metaaivm.com/v1/noise",
                "",
                False,
            ),
        ],
    )
    fallback = WebMediaFallback(backend)  # type: ignore[arg-type]
    await fallback.start()
    await fallback.start()
    assert backend.start_calls == 1

    destination = tmp_path / "files"
    url = (
        f"https://{PRIMARY_VM_ID}.metaaivm.com/media/raw/image.png"
        "?sig=secret"
    )
    first = await fallback.download_tunnel_media(
        url,
        vm_id=PRIMARY_VM_ID,
        destination_dir=destination,
        max_bytes=1024,
        timeout_s=1.0,
    )
    assert first.via == "web"
    assert first.path.read_bytes() == b"png-data"
    assert backend.list_calls == 1
    assert backend.created == [PRIMARY_VM_ID]
    assert session.stream_args[-1] == (
        "GET",
        "/media/raw/image.png?sig=secret",
    )

    second = await fallback.download_tunnel_media(
        url,
        vm_id=PRIMARY_VM_ID,
        destination_dir=destination,
        max_bytes=1024,
        timeout_s=1.0,
    )
    assert second.via == "web"
    assert backend.list_calls == 1
    assert len(backend.created) == 1
    await fallback.close()
    assert backend.close_calls == 1
    assert session.stop_event is not None and session.stop_event.is_set()


@pytest.mark.asyncio
async def test_web_media_fallback_refuses_vm_missing_from_cookie_session(
    tmp_path: Path,
) -> None:
    backend = _FallbackWebBackend(
        _ReplySession(),
        [
            MuseVM(
                SECONDARY_VM_ID,
                "other",
                "wss://hatch.metaaivm.com/v1/noise",
                "",
                True,
            )
        ],
    )
    fallback = WebMediaFallback(backend)  # type: ignore[arg-type]
    with pytest.raises(MuseTunnelMediaError):
        await fallback.download_tunnel_media(
            f"https://{PRIMARY_VM_ID}.metaaivm.com/media/raw/image.png",
            vm_id=PRIMARY_VM_ID,
            destination_dir=tmp_path / "files",
            max_bytes=1024,
        )
    assert backend.created == []
    await fallback.close()


@pytest.mark.asyncio
async def test_web_media_fallback_starts_cookie_keepalive_task(
    tmp_path: Path,
) -> None:
    backend = WebMuseBackend(
        cookie_file=tmp_path / "cookies-muse.txt",
        keepalive_s=600,
    )
    fallback = WebMediaFallback(backend)
    await fallback.start()
    task = backend._keepalive_task
    assert task is not None
    assert not task.done()
    await fallback.close()
    assert task.done()


@pytest.mark.asyncio
async def test_web_media_fallback_logs_purpose_media_on_tunnel_failure(
    tmp_path: Path,
) -> None:
    class FailingMediaSession:
        def __init__(self) -> None:
            self.finished = asyncio.Event()

        async def run(self, stop: asyncio.Event) -> str:
            self.finished.set()
            raise MuseTransportFailure(
                "Muse web Noise upgrade rejected",
                backend="web",
                phase="websocket_upgrade",
                host="hatch.metaaivm.com",
                path="/v1/noise",
                status=502,
                outcome="unreachable",
                error="InvalidStatus",
                wake_eligible=True,
            )

        async def wait_transport_ready(self, timeout: float = 20.0) -> None:
            await self.finished.wait()
            raise ConnectionError("Noise transport did not become ready")

    class MediaBackend:
        async def start(self) -> None:
            return None

        async def close(self) -> None:
            return None

        async def list_vms(self) -> List[MuseVM]:
            return [
                MuseVM(
                    PRIMARY_VM_ID,
                    "active",
                    "wss://hatch.metaaivm.com/v1/noise",
                    "",
                    True,
                    state="running",
                )
            ]

        async def create_session(self, vm: MuseVM) -> FailingMediaSession:
            return FailingMediaSession()

    fallback = WebMediaFallback(MediaBackend())  # type: ignore[arg-type]
    with _capture_logs() as logs:
        with pytest.raises(MuseTransportFailure):
            await fallback.download_tunnel_media(
                f"https://{PRIMARY_VM_ID}.metaaivm.com/media/raw/x.png",
                vm_id=PRIMARY_VM_ID,
                destination_dir=tmp_path / "files",
                max_bytes=1024,
            )
    text = "\n".join(logs)
    assert "Muse web selected VM" in text
    assert "channel=web, purpose=media" in text
    assert "Muse media tunnel session failed" in text
    assert "status=502" in text
    assert "purpose=chat" not in text
    await fallback.close()


class _StatusResponse:
    def __init__(self, status: int) -> None:
        self.status_code = status


@pytest.mark.asyncio
async def test_web_noise_upgrade_keeps_gateway_502_separate_from_proxy_502(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = WebNoiseSession(
        vm_id=PRIMARY_VM_ID,
        auth_token=AUTH_FIXTURE,
        notary_token=NOTARY_FIXTURE,
    )

    async def reject_upgrade(*args: Any, **kwargs: Any) -> Any:
        raise InvalidStatus(_StatusResponse(502))

    monkeypatch.setattr(
        "wechat_muse_bridge.muse_web.websocket_connect",
        reject_upgrade,
    )
    with pytest.raises(MuseTransportFailure) as gateway:
        await session._open()
    assert gateway.value.phase == "websocket_upgrade"
    assert gateway.value.host == "hatch.metaaivm.com"
    assert gateway.value.path == "/v1/noise"
    assert gateway.value.status == 502
    assert gateway.value.outcome == "unreachable"
    assert gateway.value.wake_eligible is True
    assert AUTH_FIXTURE not in str(gateway.value)
    assert NOTARY_FIXTURE not in str(gateway.value)

    async def reject_proxy(*args: Any, **kwargs: Any) -> Any:
        raise InvalidProxyStatus(_StatusResponse(502))

    monkeypatch.setattr(
        "wechat_muse_bridge.muse_web.websocket_connect",
        reject_proxy,
    )
    with pytest.raises(MuseTransportFailure) as proxy:
        await session._open()
    assert proxy.value.phase == "proxy_connect"
    assert proxy.value.status == 502
    assert proxy.value.error == "InvalidProxyStatus"
    assert proxy.value.wake_eligible is False
    assert AUTH_FIXTURE not in str(proxy.value)
    assert NOTARY_FIXTURE not in str(proxy.value)


class _ImmediateTransportFailure:
    def __init__(self, error: BaseException) -> None:
        self.error = error
        self.finished = asyncio.Event()

    async def run(self, stop: asyncio.Event) -> str:
        self.finished.set()
        raise self.error

    async def wait_transport_ready(self, timeout: float = 20.0) -> None:
        await self.finished.wait()
        raise ConnectionError("Noise transport did not become ready")


@pytest.mark.asyncio
async def test_web_502_client_logs_details_and_wakes_without_leaking_ids(
    tmp_path: Path,
) -> None:
    class Upgrade502Backend(MuseBackend):
        name = "web"
        app_id = "hatch-web"
        supports_wake = True
        preferred_vm_id = None

        def __init__(self) -> None:
            self.wake_calls: List[str] = []
            self.wake_called = asyncio.Event()

        async def list_vms(self) -> List[MuseVM]:
            return [
                MuseVM(
                    PRIMARY_VM_ID,
                    "active",
                    "wss://hatch.metaaivm.com/v1/noise",
                    "",
                    True,
                    state="running",
                )
            ]

        async def create_session(self, vm: MuseVM) -> _ImmediateTransportFailure:
            return _ImmediateTransportFailure(
                MuseTransportFailure(
                    "Muse web Noise upgrade rejected",
                    backend="web",
                    phase="websocket_upgrade",
                    host="hatch.metaaivm.com",
                    path="/v1/noise",
                    status=502,
                    outcome="unreachable",
                    error="InvalidStatus",
                    wake_eligible=True,
                )
            )

        async def wake_vm(self, vm: MuseVM) -> MuseWakeResult:
            self.wake_calls.append(vm.vm_id)
            self.wake_called.set()
            return MuseWakeResult(status=200)

    backend = Upgrade502Backend()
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
        await asyncio.wait_for(backend.wake_called.wait(), 1.0)
        if client._wake_tasks:
            await asyncio.gather(*list(client._wake_tasks))
    assert backend.wake_calls == [PRIMARY_VM_ID]
    text = "\n".join(logs)
    assert "Muse transport startup failed" in text
    assert "backend=web, phase=websocket_upgrade" in text
    assert "host=hatch.metaaivm.com, path=/v1/noise" in text
    assert "status=502, outcome=unreachable, error=InvalidStatus" in text
    assert "vm_state=running" in text
    assert "id_prefix=vm-sampl..." in text
    assert "wake=scheduled" in text
    assert "purpose=chat" in text
    assert "Muse VM wake requested" in text
    assert PRIMARY_VM_ID not in text
    assert AUTH_FIXTURE not in text
    assert NOTARY_FIXTURE not in text
    await client.close()


@pytest.mark.asyncio
async def test_web_502_wake_survives_transport_waiter_race(
    tmp_path: Path,
) -> None:
    class RacingSession:
        async def run(self, stop: asyncio.Event) -> str:
            raise MuseTransportFailure(
                "Muse web Noise upgrade rejected",
                backend="web",
                phase="websocket_upgrade",
                host="hatch.metaaivm.com",
                path="/v1/noise",
                status=502,
                outcome="unreachable",
                error="InvalidStatus",
                wake_eligible=True,
            )

        async def wait_transport_ready(self, timeout: float = 20.0) -> None:
            raise ConnectionError("Noise transport did not become ready")

    class Backend(MuseBackend):
        name = "web"
        app_id = "hatch-web"
        supports_wake = True
        preferred_vm_id = None

        def __init__(self) -> None:
            self.wake_calls: List[str] = []
            self.wake_called = asyncio.Event()

        async def list_vms(self) -> List[MuseVM]:
            return [
                MuseVM(
                    PRIMARY_VM_ID,
                    "active",
                    "wss://hatch.metaaivm.com/v1/noise",
                    "",
                    True,
                    state="running",
                )
            ]

        async def create_session(self, vm: MuseVM) -> RacingSession:
            return RacingSession()

        async def wake_vm(self, vm: MuseVM) -> MuseWakeResult:
            self.wake_calls.append(vm.vm_id)
            self.wake_called.set()
            return MuseWakeResult(status=200)

    backend = Backend()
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
        await asyncio.wait_for(backend.wake_called.wait(), 1.0)
        if client._wake_tasks:
            await asyncio.gather(*list(client._wake_tasks))
    assert backend.wake_calls == [PRIMARY_VM_ID]
    text = "\n".join(logs)
    assert "status=502, outcome=unreachable" in text
    assert "wake=scheduled" in text
    await client.close()


@pytest.mark.asyncio
async def test_web_suspended_vm_state_is_preserved_and_woken_proactively(
    tmp_path: Path,
) -> None:
    parsed = parse_web_vms(
        {
            "vm_id": PRIMARY_VM_ID,
            "vm_state": "SUSPENDED",
        }
    )
    assert parsed[0].state == "suspended"

    class SuspendedBackend(MuseBackend):
        name = "web"
        app_id = "hatch-web"
        supports_wake = True
        preferred_vm_id = None

        def __init__(self) -> None:
            self.wake_calls: List[str] = []
            self.wake_called = asyncio.Event()

        async def list_vms(self) -> List[MuseVM]:
            return [
                MuseVM(
                    PRIMARY_VM_ID,
                    "active",
                    "wss://hatch.metaaivm.com/v1/noise",
                    "",
                    True,
                    state="suspended",
                )
            ]

        async def create_session(self, vm: MuseVM) -> _ReplySession:
            return _ReplySession()

        async def wake_vm(self, vm: MuseVM) -> MuseWakeResult:
            self.wake_calls.append(vm.vm_id)
            self.wake_called.set()
            return MuseWakeResult(status=200)

    backend = SuspendedBackend()
    client = MuseClient(
        credentials_dir=tmp_path,
        session_id="session-fixed",
        backend=backend,
        clock=lambda: 0.0,
        wake_jitter=lambda: 0.0,
    )
    with _capture_logs() as logs:
        _, _, local_stop, _, session_task = await client._connect_once()
        await asyncio.wait_for(backend.wake_called.wait(), 1.0)
        if client._wake_tasks:
            await asyncio.gather(*list(client._wake_tasks))
        local_stop.set()
        await asyncio.wait_for(session_task, 1.0)
    assert backend.wake_calls == [PRIMARY_VM_ID]
    text = "\n".join(logs)
    assert "state=suspended" in text
    assert "reason=vm_state_suspended" in text
    assert "Muse VM wake requested" in text
    await client.close()


@pytest.mark.asyncio
async def test_web_wake_failure_does_not_degrade_cookie_auth(
    tmp_path: Path,
) -> None:
    cookie_file = tmp_path / "cookies-muse.txt"
    _write_cookies(
        cookie_file,
        [".muse.ai\tTRUE\t/\tTRUE\t0\tsession\tcookie-secret"],
    )
    wake_requests: List[Dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/session":
            return httpx.Response(
                200,
                json={"vm_id": PRIMARY_VM_ID, "vm_state": "RUNNING"},
            )
        if request.url.path == "/api/hatch/vm/wake":
            wake_requests.append(
                {
                    "method": request.method,
                    "cookie": request.headers.get("cookie", ""),
                    "body": json.loads(request.content),
                }
            )
            return httpx.Response(
                503,
                headers={"Retry-After": "45"},
                json={"error": "busy"},
            )
        raise AssertionError("unexpected request")

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    backend = WebMuseBackend(
        cookie_file=cookie_file,
        keepalive_s=0,
        client=http_client,
        clock=lambda: 1000.0,
    )
    with _capture_logs() as logs:
        vms = await backend.list_vms()
        result = await backend.wake_vm(vms[0])
    assert result is not None
    assert result.status == 503
    assert result.retry_after_s == 45.0
    assert wake_requests == [
        {
            "method": "POST",
            "cookie": "session=cookie-secret",
            "body": {"vm_id": PRIMARY_VM_ID},
        }
    ]
    health = backend.health()
    assert health["muse_auth_state"] == "ok"
    assert health["muse_backend_degraded"] is False
    text = "\n".join(logs)
    assert "cookie-secret" not in text
    assert PRIMARY_VM_ID not in text
    await http_client.aclose()


def _settings(tmp_path: Path, *, backend: str, keepalive: str = "600") -> Settings:
    return Settings.from_env(
        {
            "BRIDGE_STATE_DIR": str(tmp_path),
            "MUSE_SESSION_ID": "session-fixture",
            "WECHAT_OWNER_IDS": "owner-fixture",
            "MUSE_BACKEND": backend,
            "MUSE_WEB_COOKIE_FILE": str(tmp_path / "cookies-muse.txt"),
            "MUSE_WEB_KEEPALIVE_S": keepalive,
        }
    )


@pytest.mark.asyncio
async def test_backend_selection_defaults_to_gadget_and_supports_web_and_dual(
    tmp_path: Path,
) -> None:
    default_settings = Settings.from_env(
        {
            "BRIDGE_STATE_DIR": str(tmp_path),
            "MUSE_SESSION_ID": "session-fixture",
            "WECHAT_OWNER_IDS": "owner-fixture",
        }
    )
    assert default_settings.muse_backend == "gadget"
    assert default_settings.muse_web_cookie_file == Path("/data/cookies-muse.txt")
    default_client = make_muse_client(default_settings)
    assert default_client.backend_name == "gadget"
    assert default_client._media_fallback is None
    await default_client.close()

    web_settings = _settings(tmp_path, backend="web")
    assert web_settings.muse_backend == "web"
    assert web_settings.muse_web_keepalive_s == 600.0
    web_client = make_muse_client(web_settings)
    assert web_client.backend_name == "web"
    assert web_client._media_fallback is None
    await web_client.close()

    dual_settings = _settings(tmp_path, backend="dual")
    assert dual_settings.muse_backend == "dual"
    assert dual_settings.uses_muse_gadget is True
    assert dual_settings.uses_muse_web is True
    dual_client = make_muse_client(dual_settings)
    assert dual_client.backend_name == "gadget"
    assert isinstance(dual_client, DualMuseClient)
    assert isinstance(dual_client._fallback._backend, WebMuseBackend)
    health = dual_client.health()
    assert health["muse_backend"] == "gadget"
    assert health["muse_media_fallback"] == "web"
    assert health["muse_chat_channel"] == "gadget"
    assert health["muse_chat_fallback"] == "web"
    await dual_client.close()

    with pytest.raises(ValueError):
        _settings(tmp_path, backend="unknown")
    with pytest.raises(ValueError):
        _settings(tmp_path, backend="web", keepalive="-1")
    with pytest.raises(ValueError, match="MUSE_SESSION_ID"):
        Settings.from_env({"BRIDGE_STATE_DIR": str(tmp_path)})

