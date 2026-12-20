"""Long-running asyncio service wiring."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import signal
import time
from typing import Any, Dict, Optional

from . import __version__
from .bridge import (
    BridgeCoordinator,
    EVENT_RECEIVED_AT_KEY,
    EVENT_JUST_RECONNECTED_KEY,
    EVENT_CONNECTION_AGE_MS_KEY,
    EVENT_MUSE_STATUS_KEY,
    EVENT_RECEIVED_WALL_MS_KEY,
    EVENT_SEQ_GAP_KEY,
    MediaFetcher,
    MuseReplyRouter,
    TypingManager,
)
from .config import Settings
from .device_tools import DeviceToolExecutor
from .dual_client import DualMuseClient
from .ilink_client import (
    IlinkApi,
    IlinkClient,
    IlinkPoller,
    WechatAuthError,
    load_ilink_session,
)
from .logging_setup import configure_logging
from .media import MessageConverter, build_transcriber
from .muse_client import GadgetMuseBackend, MuseClient
from .muse_web import WebMediaFallback, WebMuseBackend
from .push_server import PushServer
from .storage import (
    ContextStore,
    DurableInbox,
    JsonRecordStore,
    SeenStore,
    atomic_write_json,
)
from .text import FilePolicy, WidgetRegistry

log = logging.getLogger(__name__)
HEARTBEAT_INTERVAL_S = 15.0


async def _poll_loop(
    *,
    settings: Settings,
    poller: IlinkPoller,
    ilink: IlinkClient,
    coordinator: BridgeCoordinator,
    stop: asyncio.Event,
) -> None:
    backoff = settings.reconnect_base_s
    next_fetch: Optional[asyncio.Task] = None

    async def cancel_next_fetch() -> None:
        nonlocal next_fetch
        task = next_fetch
        next_fetch = None
        if task is None:
            return
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    try:
        while not stop.is_set():
            if next_fetch is None:
                next_fetch = asyncio.create_task(
                    poller.fetch_once(),
                    name="wechat-getupdates",
                )
            try:
                fetched = await next_fetch
                next_fetch = None
            except WechatAuthError:
                next_fetch = None
                coordinator.wechat_logged_in = False
                coordinator.last_safe_error = "wechat_auth"
                log.error(
                    "WeChat login expired; run the login command, then the bridge will reload the session"
                )
                try:
                    await asyncio.wait_for(stop.wait(), timeout=15.0)
                except asyncio.TimeoutError:
                    replacement = load_ilink_session(settings.state_dir)
                    if replacement is not None and (
                        replacement.bot_token != ilink.api.token
                        or replacement.base_url != ilink.api.base_url
                    ):
                        ilink.api.set_session(
                            replacement.bot_token,
                            replacement.base_url,
                        )
                continue
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                next_fetch = None
                coordinator.wechat_logged_in = False
                coordinator.last_safe_error = f"poll_{type(exc).__name__}"
                log.warning(
                    "WeChat poll failed (%s); retrying in %.0fs",
                    type(exc).__name__,
                    backoff,
                )
                try:
                    await asyncio.wait_for(stop.wait(), timeout=backoff)
                except asyncio.TimeoutError:
                    pass
                backoff = min(backoff * 2, settings.reconnect_max_s)
                continue

            if stop.is_set():
                break

            # fetch_once already advanced the in-memory cursor. Dispatch the
            # next long poll before touching the previous response on disk.
            next_fetch = asyncio.create_task(
                poller.fetch_once(),
                name="wechat-getupdates",
            )
            await asyncio.sleep(0)
            if stop.is_set():
                await cancel_next_fetch()

            def notify_typing(entry: Dict[str, Any]) -> None:
                try:
                    coordinator.notify_incoming(
                        entry,
                        poll_return_at=fetched.poll_returned_at,
                    )
                except Exception as exc:
                    log.warning(
                        "WeChat incoming typing trigger failed (%s)",
                        type(exc).__name__,
                    )

            try:
                result = poller.process_fetch(
                    fetched,
                    settings.wechat_owner_ids,
                    on_queued=notify_typing,
                )
            except asyncio.CancelledError:
                await cancel_next_fetch()
                raise
            except Exception as exc:
                await cancel_next_fetch()
                poller.rollback_uncommitted_cursor()
                coordinator.wechat_logged_in = False
                coordinator.last_safe_error = f"poll_commit_{type(exc).__name__}"
                log.warning(
                    "WeChat poll batch commit failed (%s); retrying in %.0fs",
                    type(exc).__name__,
                    backoff,
                )
                try:
                    await asyncio.wait_for(stop.wait(), timeout=backoff)
                except asyncio.TimeoutError:
                    pass
                backoff = min(backoff * 2, settings.reconnect_max_s)
                continue

            coordinator.wechat_logged_in = True
            coordinator.last_safe_error = None
            backoff = settings.reconnect_base_s
            if result.dropped_unlisted:
                log.warning(
                    "dropped %d messages from non-whitelisted senders",
                    result.dropped_unlisted,
                )
            if result.dropped_group:
                log.info("dropped %d group messages", result.dropped_group)

            # Let the just-created typing task run before waiting on the long
            # poll that is already in flight.
            await asyncio.sleep(0)
            if (
                not result.queued
                and not result.dropped_unlisted
                and not result.dropped_group
                and not result.dropped_duplicate
                and not result.updated_cursor
            ):
                try:
                    await asyncio.wait_for(stop.wait(), timeout=0.2)
                except asyncio.TimeoutError:
                    pass
    finally:
        await cancel_next_fetch()


async def _muse_loop(
    *,
    muse: MuseClient,
    event_queue: asyncio.Queue,
    stop: asyncio.Event,
) -> None:
    last_reconnect_count = getattr(muse, "reconnect_count", 0)
    if not isinstance(last_reconnect_count, int):
        last_reconnect_count = 0
    last_seq = None
    try:
        async for event in muse.events():
            if stop.is_set():
                break
            if isinstance(event, dict):
                event = dict(event)
                event[EVENT_RECEIVED_AT_KEY] = time.monotonic()
                event[EVENT_RECEIVED_WALL_MS_KEY] = int(time.time() * 1000)
                reconnect_count = getattr(muse, "reconnect_count", 0)
                if not isinstance(reconnect_count, int):
                    reconnect_count = 0
                event[EVENT_MUSE_STATUS_KEY] = str(
                    getattr(muse, "status", "unknown") or "unknown"
                )
                event[EVENT_JUST_RECONNECTED_KEY] = (
                    reconnect_count > last_reconnect_count
                )
                last_reconnect_count = reconnect_count
                connected_at = getattr(muse, "connected_at", None)
                received_at = event[EVENT_RECEIVED_AT_KEY]
                if (
                    isinstance(connected_at, (int, float))
                    and not isinstance(connected_at, bool)
                    and connected_at <= received_at
                ):
                    event[EVENT_CONNECTION_AGE_MS_KEY] = max(
                        0,
                        int((received_at - connected_at) * 1000),
                    )
                seq = event.get("seq")
                if isinstance(seq, int) and not isinstance(seq, bool):
                    event[EVENT_SEQ_GAP_KEY] = (
                        seq - last_seq if last_seq is not None else None
                    )
                    last_seq = seq
            await event_queue.put(event)
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        log.warning("Muse event loop stopped unexpectedly (%s)", type(exc).__name__)


async def _muse_event_worker(
    *,
    event_queue: asyncio.Queue,
    coordinator: BridgeCoordinator,
    stop: asyncio.Event,
) -> None:
    while not stop.is_set():
        try:
            delay = coordinator.next_stream_flush_delay()
            if delay is not None and delay <= 0:
                await coordinator.flush_due_streams()
                continue
            if delay is None:
                event = await event_queue.get()
            else:
                event = await asyncio.wait_for(
                    event_queue.get(),
                    timeout=delay,
                )
        except asyncio.TimeoutError:
            try:
                await coordinator.flush_due_streams()
            except Exception as exc:
                log.warning("streaming flush failed (%s)", type(exc).__name__)
                await asyncio.sleep(0.05)
            continue
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.warning("Muse event queue wait failed (%s)", type(exc).__name__)
            await asyncio.sleep(0.05)
            continue
        try:
            await coordinator.handle_muse_event(event)
        except Exception as exc:
            log.warning("Muse event processing failed (%s)", type(exc).__name__)
        finally:
            event_queue.task_done()


async def _heartbeat_loop(
    *,
    settings: Settings,
    coordinator: BridgeCoordinator,
    stop: asyncio.Event,
) -> None:
    while not stop.is_set():
        snapshot = coordinator.health_snapshot()
        snapshot.update(
            {
                "timestamp": time.time(),
                "pid": os.getpid(),
                "version": __version__,
            }
        )
        try:
            atomic_write_json(settings.state_dir / "heartbeat.json", snapshot)
        except OSError as exc:
            log.warning("heartbeat write failed (%s)", type(exc).__name__)
        try:
            await asyncio.wait_for(stop.wait(), timeout=HEARTBEAT_INTERVAL_S)
        except asyncio.TimeoutError:
            pass


def make_muse_client(settings: Settings) -> MuseClient:
    common = {
        "credentials_dir": settings.muse_credentials_dir,
        "session_id": settings.muse_session_id,
        "vm_id": settings.muse_vm_id,
        "reconnect_base_s": settings.reconnect_base_s,
        "reconnect_max_s": settings.reconnect_max_s,
        "healthy_session_s": settings.healthy_session_s,
    }
    device_tools = None
    if settings.device_tools_enabled and settings.uses_muse_gadget:
        device_tools = DeviceToolExecutor(
            workdir=settings.device_workspace_dir,
            timeout_ms=settings.device_tools_timeout_ms,
            output_bytes=settings.device_tools_output_bytes,
        )
    elif settings.device_tools_enabled:
        log.warning(
            "DEVICE_TOOLS=on is ignored for MUSE_BACKEND=web; "
            "cookie-only sessions never register device tools"
        )
    if settings.muse_backend == "web":
        return MuseClient(
            backend=WebMuseBackend(
                cookie_file=settings.muse_web_cookie_file,
                keepalive_s=settings.muse_web_keepalive_s,
            ),
            **common,
        )
    if settings.muse_backend == "dual":
        web_backend = WebMuseBackend(
            cookie_file=settings.muse_web_cookie_file,
            keepalive_s=settings.muse_web_keepalive_s,
        )
        if settings.dual_chat_fallback:
            return DualMuseClient(
                MuseClient(
                    backend=GadgetMuseBackend(
                        settings.muse_credentials_dir,
                        device_tools=device_tools,
                    ),
                    **common,
                ),
                MuseClient(
                    backend=web_backend,
                    **common,
                ),
            )
        return MuseClient(
            backend=GadgetMuseBackend(
                settings.muse_credentials_dir,
                device_tools=device_tools,
            ),
            media_fallback=WebMediaFallback(web_backend),
            **common,
        )
    return MuseClient(
        backend=GadgetMuseBackend(
            settings.muse_credentials_dir,
            device_tools=device_tools,
        ),
        **common,
    )


async def run_service(
    settings: Settings,
    *,
    stop_event: Optional[asyncio.Event] = None,
) -> int:
    settings.ensure_directories()
    configure_logging(settings)
    if not settings.wechat_owner_ids:
        log.error("WECHAT_OWNER_IDS is empty; refusing to start fail-open")
        return 2
    session = load_ilink_session(settings.state_dir)
    if session is None:
        log.error("WeChat login is missing; run `wechat-muse-bridge login` first")
        return 2

    stop = stop_event or asyncio.Event()
    contexts = ContextStore(settings.wechat_dir / "contexts.json")
    api = IlinkApi(base_url=session.base_url, token=session.bot_token)
    ilink = IlinkClient(
        api=api,
        cdn_base_url=settings.wechat_cdn_base_url,
        context_store=contexts,
        max_outbound_file_bytes=settings.max_outbound_file_bytes,
    )
    inbox = DurableInbox(settings.queue_dir)
    recovered = inbox.recover()
    seen = SeenStore(settings.wechat_dir / "seen_ids.json")
    poller = IlinkPoller(
        client=ilink,
        wechat_dir=settings.wechat_dir,
        inbox=inbox,
        seen=seen,
        contexts=contexts,
    )
    poller.reconcile_recovered(recovered["pending"])
    muse = make_muse_client(settings)
    transcriber = build_transcriber(
        enabled=settings.stt_enabled,
        model_path=settings.stt_model_path,
        language=settings.stt_language,
    )
    converter = MessageConverter(
        ilink=ilink,
        files_dir=settings.files_dir,
        media_dir=settings.media_dir,
        max_inbound_file_bytes=settings.max_inbound_file_bytes,
        max_download_bytes=settings.max_download_bytes,
        max_extracted_text_chars=settings.max_extracted_text_chars,
        transcriber=transcriber,
    )
    file_policy = FilePolicy([settings.files_dir, *settings.file_allowed_dirs])
    media_fetcher = MediaFetcher()
    widgets = WidgetRegistry()
    outbound_seen = JsonRecordStore(
        settings.wechat_dir / "outbound_seen.json", max_items=2000
    )
    selection_store = JsonRecordStore(
        settings.wechat_dir / "options.json", max_items=20
    )
    typing_seen = JsonRecordStore(
        settings.wechat_dir / "typing_seen.json", max_items=5000
    )
    typing = TypingManager(
        ilink=ilink,
        interval_s=settings.typing_interval_s,
        idle_timeout_s=settings.typing_idle_timeout_s,
        session_id=settings.muse_session_id,
        seen_store=typing_seen,
    )
    router = MuseReplyRouter(
        session_id=settings.muse_session_id,
        owner_provider=lambda: None,
        widgets=widgets,
        outbound_seen=outbound_seen,
        selection_store=selection_store,
        file_policy=file_policy,
        media_fetcher=media_fetcher,
        outbound_dir=settings.media_dir / "outbound",
        max_outbound_file_bytes=settings.max_outbound_file_bytes,
        tunnel_media_source=muse,
        tunnel_files_dir=settings.files_dir,
        stream_flush_delay_s=settings.stream_flush_delay_s,
        stream_first_flush_chars=settings.stream_first_flush_chars,
        stream_flush_chars=settings.stream_flush_chars,
        stream_min_flush_chars=settings.stream_min_flush_chars,
        stream_early_send_enabled=settings.stream_early_send_enabled,
    )
    quote_cache = JsonRecordStore(
        settings.wechat_dir / "quote_cache.json", max_items=500
    )
    coordinator = BridgeCoordinator(
        settings=settings,
        ilink=ilink,
        muse=muse,
        inbox=inbox,
        contexts=contexts,
        converter=converter,
        router=router,
        typing=typing,
        quote_cache=quote_cache,
    )
    router.owner_provider = coordinator.owner_provider

    push_server: Optional[PushServer] = None
    if settings.push_port != 0:
        push_server = PushServer(
            host=settings.push_host,
            port=settings.push_port,
            health_handler=coordinator.health_snapshot,
            push_handler=coordinator.proactive_push,
        )
        await push_server.start()
        log.info("local push/health server listening on loopback port %d", push_server.port)

    muse_event_queue: asyncio.Queue = asyncio.Queue(maxsize=2000)
    task_map: Dict[str, asyncio.Task] = {
        "wechat-poll": asyncio.create_task(
            _poll_loop(
                settings=settings,
                poller=poller,
                ilink=ilink,
                coordinator=coordinator,
                stop=stop,
            ),
            name="wechat-poll",
        ),
        "muse-events": asyncio.create_task(
            _muse_loop(muse=muse, event_queue=muse_event_queue, stop=stop),
            name="muse-events",
        ),
        "muse-event-worker": asyncio.create_task(
            _muse_event_worker(
                event_queue=muse_event_queue,
                coordinator=coordinator,
                stop=stop,
            ),
            name="muse-event-worker",
        ),
        "muse-inbox": asyncio.create_task(
            coordinator.inbox_worker(stop),
            name="muse-inbox",
        ),
        "wechat-outbound": asyncio.create_task(
            coordinator.outbound_worker(), name="wechat-outbound"
        ),
        "heartbeat": asyncio.create_task(
            _heartbeat_loop(
                settings=settings,
                coordinator=coordinator,
                stop=stop,
            ),
            name="heartbeat",
        ),
    }
    await coordinator.announce_recovered_ambiguous()

    loop = asyncio.get_running_loop()
    installed_signals = []
    if stop_event is None:
        for signal_name in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(signal_name, stop.set)
                installed_signals.append(signal_name)
            except (NotImplementedError, RuntimeError):
                pass
    try:
        await stop.wait()
    finally:
        for signal_name in installed_signals:
            with contextlib.suppress(NotImplementedError):
                loop.remove_signal_handler(signal_name)
        if push_server is not None:
            await push_server.stop()
        eager_shutdown = ("wechat-poll", "muse-events", "muse-event-worker", "heartbeat")
        for name in eager_shutdown:
            task_map[name].cancel()
        await asyncio.gather(
            *(task_map[name] for name in eager_shutdown),
            return_exceptions=True,
        )
        await coordinator.stop_background_tasks()
        outbound_task = task_map["wechat-outbound"]
        with contextlib.suppress(asyncio.QueueFull):
            coordinator.outbound_queue.put_nowait(None)
        try:
            await asyncio.wait_for(outbound_task, timeout=10.0)
        except (asyncio.TimeoutError, asyncio.CancelledError):
            outbound_task.cancel()
        inbox_task = task_map["muse-inbox"]
        inbox_task.cancel()
        await asyncio.gather(
            inbox_task,
            outbound_task,
            return_exceptions=True,
        )
        await typing.stop()
        await muse.close()
        await media_fetcher.close()
        await ilink.close()
    return 0

