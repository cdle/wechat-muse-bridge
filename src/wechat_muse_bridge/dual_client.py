"""Dual Muse client with gadget-primary chat and cookie fallback."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections import deque
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, AsyncIterator, Callable, Deque, Dict, Mapping, Optional, Sequence

from .muse_client import (
    MuseAck,
    MuseClient,
    MuseImage,
    MuseSendRejected,
    MuseSendUncertain,
    MuseTunnelMedia,
    MuseTunnelMediaError,
    MuseUnavailable,
    MuseValidationError,
    owned_vm_media_path,
)

log = logging.getLogger(__name__)

GADGET_CHANNEL = "gadget"
WEB_CHANNEL = "web"
DEFAULT_GADGET_FAILURE_GRACE_S = 0.0
DEFAULT_GADGET_AUTH_GRACE_S = 0.0
DEFAULT_GADGET_RECOVERY_STABLE_S = 10.0
DEFAULT_STATE_POLL_S = 0.2
DEFAULT_FALLBACK_CONNECT_WAIT_S = 5.0
EVENT_BUFFER_ITEMS = 512
AUTH_FAILURE_NAMES = frozenset({"MuseAuthError", "MuseCredentialsError"})


def _tunnel_status(error: Optional[BaseException]) -> Optional[int]:
    value = getattr(error, "status", None)
    return value if isinstance(value, int) and not isinstance(value, bool) else None


@dataclass(frozen=True)
class _BufferedEvent:
    event: Dict[str, Any]
    received_at: float
    primary_connected: bool
    fallback_connected: bool


class DualMuseClient:
    """Run gadget and web clients as independent connections behind one interface.

    Only the active channel's subscription events are yielded. The standby
    channel remains connected so failover does not wait for a fresh handshake
    and recovery does not lose subscription events.
    """

    def __init__(
        self,
        primary: MuseClient,
        fallback: MuseClient,
        *,
        gadget_failure_grace_s: float = DEFAULT_GADGET_FAILURE_GRACE_S,
        gadget_auth_grace_s: float = DEFAULT_GADGET_AUTH_GRACE_S,
        gadget_recovery_stable_s: float = DEFAULT_GADGET_RECOVERY_STABLE_S,
        state_poll_s: float = DEFAULT_STATE_POLL_S,
        fallback_connect_wait_s: float = DEFAULT_FALLBACK_CONNECT_WAIT_S,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        for name, value in (
            ("gadget_failure_grace_s", gadget_failure_grace_s),
            ("gadget_auth_grace_s", gadget_auth_grace_s),
            ("gadget_recovery_stable_s", gadget_recovery_stable_s),
            ("state_poll_s", state_poll_s),
            ("fallback_connect_wait_s", fallback_connect_wait_s),
        ):
            if value < 0:
                raise ValueError(f"{name} must not be negative")
        if state_poll_s == 0:
            raise ValueError("state_poll_s must be positive")

        self._primary = primary
        self._fallback = fallback
        self._gadget_failure_grace_s = float(gadget_failure_grace_s)
        self._gadget_auth_grace_s = float(gadget_auth_grace_s)
        self._gadget_recovery_stable_s = float(gadget_recovery_stable_s)
        self._state_poll_s = float(state_poll_s)
        self._fallback_connect_wait_s = float(fallback_connect_wait_s)
        self._clock = clock

        self._active_channel = GADGET_CHANNEL
        self._channel_reason = "primary"
        self._stop = asyncio.Event()
        self._wake = asyncio.Event()
        self._event_space = asyncio.Event()
        self._events_claimed = False
        self._primary_down_since: Optional[float] = None
        self._primary_connected_since: Optional[float] = None
        self._vm_mismatch_logged = False

    @property
    def backend_name(self) -> str:
        return str(getattr(self._primary, "backend_name", GADGET_CHANNEL))

    @property
    def connected(self) -> bool:
        return bool(self._primary.connected or self._fallback.connected)

    @property
    def status(self) -> str:
        if self.connected:
            return "connected"
        states = {
            str(getattr(self._primary, "status", "")),
            str(getattr(self._fallback, "status", "")),
        }
        if "starting" in states:
            return "starting"
        if states == {"stopped"}:
            return "stopped"
        return "disconnected"

    @property
    def connected_at(self) -> Optional[float]:
        active = self._client_for(self._active_channel)
        if active.connected:
            return getattr(active, "connected_at", None)
        for client in (self._primary, self._fallback):
            if client.connected:
                return getattr(client, "connected_at", None)
        return None

    @property
    def reconnect_count(self) -> int:
        value = getattr(self._client_for(self._active_channel), "reconnect_count", 0)
        if isinstance(value, int) and not isinstance(value, bool):
            return max(0, value)
        return 0

    @property
    def active_channel(self) -> str:
        return self._active_channel

    @property
    def channel_reason(self) -> str:
        return self._channel_reason

    @property
    def vm_id_current(self) -> Optional[str]:
        active = self._client_for(self._active_channel)
        value = getattr(active, "vm_id_current", None)
        if isinstance(value, str) and value:
            return value
        for client in (self._primary, self._fallback):
            value = getattr(client, "vm_id_current", None)
            if isinstance(value, str) and value:
                return value
        return None

    @property
    def vm_name_current(self) -> Optional[str]:
        active = self._client_for(self._active_channel)
        value = getattr(active, "vm_name_current", None)
        if isinstance(value, str) and value:
            return value
        for client in (self._primary, self._fallback):
            value = getattr(client, "vm_name_current", None)
            if isinstance(value, str) and value:
                return value
        return None

    @property
    def device_id_current(self) -> Optional[str]:
        if self._active_channel == GADGET_CHANNEL and self._primary.connected:
            return self._primary.device_id_current
        return None

    def _client_for(self, channel: str) -> MuseClient:
        return self._primary if channel == GADGET_CHANNEL else self._fallback

    def _channels_have_same_vm(self) -> bool:
        primary_vm = getattr(self._primary, "vm_id_current", None)
        web_vm = getattr(self._fallback, "vm_id_current", None)
        if not primary_vm or not web_vm:
            return True
        return primary_vm == web_vm

    def _sync_vm_binding(self) -> None:
        primary_vm = getattr(self._primary, "vm_id_current", None)
        web_vm = getattr(self._fallback, "vm_id_current", None)
        if primary_vm and not web_vm:
            with contextlib.suppress(AttributeError):
                self._fallback.vm_id = primary_vm
        elif web_vm and not primary_vm:
            with contextlib.suppress(AttributeError):
                self._primary.vm_id = web_vm
        if primary_vm and web_vm and primary_vm != web_vm:
            if not self._vm_mismatch_logged:
                self._vm_mismatch_logged = True
                log.warning(
                    "Muse dual channels selected different VMs; "
                    "cookie chat fallback is paused until they align"
                )
        elif primary_vm and primary_vm == web_vm:
            self._vm_mismatch_logged = False

    def _primary_auth_failed(self) -> bool:
        error_name = getattr(self._primary, "last_error", None)
        return isinstance(error_name, str) and error_name in AUTH_FAILURE_NAMES

    def _primary_starting(self) -> bool:
        return str(getattr(self._primary, "status", "")).lower() == "starting"

    def _switch_channel(self, channel: str, reason: str) -> None:
        if channel == self._active_channel:
            return
        previous = self._active_channel
        self._active_channel = channel
        self._channel_reason = reason
        message = (
            "Muse dual chat channel switched "
            "(from=%s, to=%s, reason=%s, gadget_connected=%s, "
            "web_connected=%s, purpose=chat)"
        )
        args = (
            previous,
            channel,
            reason,
            bool(self._primary.connected),
            bool(self._fallback.connected),
        )
        if channel == WEB_CHANNEL:
            log.warning(message, *args)
        else:
            log.info(message, *args)
        self._wake.set()

    def _update_channel_state(self, now: Optional[float] = None) -> None:
        current = self._clock() if now is None else now
        primary_up = bool(self._primary.connected)
        fallback_up = bool(self._fallback.connected)
        same_vm = self._channels_have_same_vm()

        if primary_up:
            if self._primary_connected_since is None:
                self._primary_connected_since = current
            if (
                self._primary_down_since is not None
                and current - self._primary_connected_since
                >= self._gadget_recovery_stable_s
            ):
                self._primary_down_since = None
        else:
            self._primary_connected_since = None
            if self._primary_down_since is None:
                self._primary_down_since = current

        if self._active_channel == GADGET_CHANNEL:
            if not primary_up and same_vm and not self._primary_starting():
                down_for = current - (
                    self._primary_down_since
                    if self._primary_down_since is not None
                    else current
                )
                auth_failed = self._primary_auth_failed()
                grace = (
                    self._gadget_auth_grace_s
                    if auth_failed
                    else self._gadget_failure_grace_s
                )
                if down_for >= grace:
                    self._switch_channel(
                        WEB_CHANNEL,
                        "gadget_auth_failure" if auth_failed else "gadget_unavailable",
                    )
            return

        if primary_up and same_vm:
            connected_for = current - (
                self._primary_connected_since
                if self._primary_connected_since is not None
                else current
            )
            if connected_for >= self._gadget_recovery_stable_s:
                self._switch_channel(
                    GADGET_CHANNEL,
                    "gadget_recovered" if fallback_up else "web_unavailable",
                )

    async def wait_connected(self, timeout: Optional[float] = None) -> None:
        async def wait_loop() -> None:
            while not self.connected:
                await asyncio.sleep(0.05)

        if timeout is None:
            await wait_loop()
        else:
            await asyncio.wait_for(wait_loop(), timeout=timeout)

    def stop(self) -> None:
        self._stop.set()
        self._wake.set()
        self._event_space.set()
        self._primary.stop()
        self._fallback.stop()

    async def close(self) -> None:
        self.stop()
        try:
            await self._primary.close()
        finally:
            await self._fallback.close()

    async def _consume_events(
        self,
        channel: str,
        client: MuseClient,
        queue: Deque[_BufferedEvent],
    ) -> None:
        iterator = client.events()
        try:
            async for event in iterator:
                if self._stop.is_set():
                    break
                while (
                    len(queue) >= EVENT_BUFFER_ITEMS
                    and not self._stop.is_set()
                ):
                    self._event_space.clear()
                    await self._event_space.wait()
                if self._stop.is_set():
                    break
                queue.append(
                    _BufferedEvent(
                        event=event,
                        received_at=self._clock(),
                        primary_connected=bool(self._primary.connected),
                        fallback_connected=bool(self._fallback.connected),
                    )
                )
                self._wake.set()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.warning(
                "Muse dual event loop ended unexpectedly "
                "(channel=%s, purpose=chat, error=%s)",
                channel,
                type(exc).__name__,
            )
            self._wake.set()
        finally:
            try:
                await iterator.aclose()
            except (Exception, asyncio.CancelledError):
                pass

    def _discard_inactive_duplicates(
        self,
        active_channel: str,
        primary_connected: bool,
        fallback_connected: bool,
        primary_events: Deque[_BufferedEvent],
        fallback_events: Deque[_BufferedEvent],
    ) -> None:
        if not (primary_connected and fallback_connected):
            return
        before = len(primary_events) + len(fallback_events)
        if active_channel == GADGET_CHANNEL:
            retained = [
                item for item in fallback_events if not item.primary_connected
            ]
            fallback_events.clear()
            fallback_events.extend(retained)
        else:
            retained = [
                item for item in primary_events if not item.fallback_connected
            ]
            primary_events.clear()
            primary_events.extend(retained)
        if len(primary_events) + len(fallback_events) < before:
            self._event_space.set()

    def _next_buffered_event(
        self,
        active_channel: str,
        primary_events: Deque[_BufferedEvent],
        fallback_events: Deque[_BufferedEvent],
    ) -> Optional[Dict[str, Any]]:
        candidates = []

        def add_candidate(
            queue: Deque[_BufferedEvent],
            eligible: Callable[[_BufferedEvent], bool],
        ) -> None:
            for index, item in enumerate(queue):
                if eligible(item):
                    candidates.append((item.received_at, queue, index, item))
                    return

        if active_channel == GADGET_CHANNEL:
            add_candidate(primary_events, lambda item: True)
            add_candidate(
                fallback_events,
                lambda item: not item.primary_connected,
            )
        else:
            add_candidate(fallback_events, lambda item: True)
            add_candidate(
                primary_events,
                lambda item: not item.fallback_connected,
            )
        if not candidates:
            return None
        _, queue, index, selected = min(
            candidates,
            key=lambda candidate: candidate[0],
        )
        del queue[index]
        self._event_space.set()
        return selected.event

    async def events(self) -> AsyncIterator[Dict[str, Any]]:
        if self._events_claimed:
            raise RuntimeError("DualMuseClient.events() may only be consumed once")
        self._events_claimed = True
        primary_events: Deque[_BufferedEvent] = deque(maxlen=EVENT_BUFFER_ITEMS)
        fallback_events: Deque[_BufferedEvent] = deque(maxlen=EVENT_BUFFER_ITEMS)
        tasks = [
            asyncio.create_task(
                self._consume_events(GADGET_CHANNEL, self._primary, primary_events),
                name="muse-dual-gadget-events",
            ),
            asyncio.create_task(
                self._consume_events(WEB_CHANNEL, self._fallback, fallback_events),
                name="muse-dual-web-events",
            ),
        ]
        log.info(
            "Muse dual chat failover active "
            "(purpose=chat, active=%s, failure_grace_s=%.1f, "
            "auth_grace_s=%.1f, recovery_stable_s=%.1f)",
            self._active_channel,
            self._gadget_failure_grace_s,
            self._gadget_auth_grace_s,
            self._gadget_recovery_stable_s,
        )
        try:
            while not self._stop.is_set():
                self._wake.clear()
                self._sync_vm_binding()
                self._update_channel_state()
                self._discard_inactive_duplicates(
                    self._active_channel,
                    bool(self._primary.connected),
                    bool(self._fallback.connected),
                    primary_events,
                    fallback_events,
                )
                event = self._next_buffered_event(
                    self._active_channel,
                    primary_events,
                    fallback_events,
                )
                if event is not None:
                    yield event
                    continue
                try:
                    await asyncio.wait_for(
                        self._wake.wait(),
                        timeout=self._state_poll_s,
                    )
                except asyncio.TimeoutError:
                    pass
        finally:
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    def _send_candidates(self) -> Sequence[str]:
        preferred = self._active_channel
        other = WEB_CHANNEL if preferred == GADGET_CHANNEL else GADGET_CHANNEL
        if not self._channels_have_same_vm():
            return (preferred,)
        return (preferred, other)

    async def send_message(
        self,
        text: str,
        images: Sequence[MuseImage] = (),
        *,
        session_id: Optional[str] = None,
    ) -> MuseAck:
        chosen_session = session_id or self._session_id()
        if chosen_session != self._session_id():
            raise MuseValidationError("session_id is fixed by MUSE_SESSION_ID")
        return await self.send_message_to_session(
            chosen_session,
            text,
            images,
        )

    async def send_message_to_session(
        self,
        session_id: str,
        text: str,
        images: Sequence[MuseImage] = (),
    ) -> MuseAck:
        if (
            not isinstance(session_id, str)
            or not session_id.strip()
            or session_id != session_id.strip()
        ):
            raise MuseValidationError("session_id must not be empty or padded")

        self._sync_vm_binding()
        self._update_channel_state()
        preferred = self._active_channel
        preferred_error: Optional[BaseException] = None
        preferred_disconnected = False

        for channel in self._send_candidates():
            client = self._client_for(channel)
            if not client.connected:
                if channel == preferred:
                    preferred_disconnected = True
                continue
            try:
                sender = getattr(client, "send_message_to_session", None)
                if callable(sender):
                    ack = await sender(session_id, text, images)
                else:
                    ack = await client.send_message(
                        text,
                        images,
                        session_id=session_id,
                    )
            except MuseValidationError:
                raise
            except MuseSendUncertain as exc:
                log.warning(
                    "Muse chat send result "
                    "(channel=%s, result=uncertain, error=%s, purpose=chat)",
                    channel,
                    type(exc).__name__,
                )
                raise
            except (MuseUnavailable, MuseSendRejected) as exc:
                if channel == preferred:
                    preferred_error = exc
                    continue
                reason = (
                    type(preferred_error).__name__
                    if preferred_error is not None
                    else ("preferred_disconnected" if preferred_disconnected else "preferred_unavailable")
                )
                log.warning(
                    "Muse chat send fallback result "
                    "(preferred=%s, channel=%s, result=failed, "
                    "reason=%s, error=%s, purpose=chat)",
                    preferred,
                    channel,
                    reason,
                    type(exc).__name__,
                )
                raise
            if isinstance(ack, MuseAck):
                ack = replace(ack, channel=channel)

            if channel == preferred:
                log.info(
                    "Muse chat send result "
                    "(channel=%s, result=ok, purpose=chat)",
                    channel,
                )
            else:
                reason = (
                    type(preferred_error).__name__
                    if preferred_error is not None
                    else ("preferred_disconnected" if preferred_disconnected else "preferred_unavailable")
                )
                log.warning(
                    "Muse chat send fallback result "
                    "(preferred=%s, channel=%s, result=ok, reason=%s, "
                    "purpose=chat)",
                    preferred,
                    channel,
                    reason,
                )
            return ack

        if preferred_error is not None:
            raise preferred_error
        raise MuseUnavailable("Muse chat is not connected")

    def _session_id(self) -> str:
        return str(getattr(self._primary, "session_id", ""))

    def owns_tunnel_media_url(self, url: str) -> bool:
        return owned_vm_media_path(url, self.vm_id_current) is not None

    async def download_tunnel_media(
        self,
        url: str,
        *,
        destination_dir: Path,
        max_bytes: int,
        timeout_s: float = 60.0,
    ) -> MuseTunnelMedia:
        if owned_vm_media_path(url, self.vm_id_current) is None:
            raise MuseTunnelMediaError("media URL is not owned by the current VM")

        primary_error: Optional[BaseException] = None
        if self._primary.connected:
            try:
                return await self._primary.download_tunnel_media(
                    url,
                    destination_dir=destination_dir,
                    max_bytes=max_bytes,
                    timeout_s=timeout_s,
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                primary_error = exc

        fallback_error: Optional[BaseException] = None
        try:
            if not self._fallback.connected:
                await self._fallback.wait_connected(
                    timeout=min(self._fallback_connect_wait_s, timeout_s)
                )
            result = await self._fallback.download_tunnel_media(
                url,
                destination_dir=destination_dir,
                max_bytes=max_bytes,
                timeout_s=timeout_s,
            )
            log.info(
                "Muse tunnel media delivered via cookie fallback "
                "(channel=web, purpose=media, status=200, "
                "primary_status=%s, primary_error=%s)",
                _tunnel_status(primary_error)
                if _tunnel_status(primary_error) is not None
                else "none",
                type(primary_error).__name__
                if primary_error is not None
                else "not_attempted",
            )
            return result
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            fallback_error = exc

        if primary_error is None:
            raise fallback_error
        primary_status = _tunnel_status(primary_error)
        fallback_status = _tunnel_status(fallback_error)
        raise MuseTunnelMediaError(
            "Muse tunnel media failed on gadget and cookie backends",
            status=primary_status,
            primary_status=primary_status,
            fallback_status=fallback_status,
            primary_error=type(primary_error).__name__,
            fallback_error=type(fallback_error).__name__,
        ) from fallback_error

    def health(self) -> Mapping[str, Any]:
        self._update_channel_state()

        def client_health(client: MuseClient) -> Dict[str, Any]:
            getter = getattr(client, "health", None)
            if not callable(getter):
                return {}
            try:
                value = getter()
            except Exception:
                return {}
            return dict(value) if isinstance(value, Mapping) else {}

        primary_health = client_health(self._primary)
        fallback_health = client_health(self._fallback)
        details = dict(primary_health)
        details["muse_backend"] = self.backend_name
        details["muse_backend_degraded"] = bool(
            primary_health.get("muse_backend_degraded", False)
            or not self._primary.connected
        )
        details.setdefault("muse_auth_state", "unknown")
        details["muse_chat_channel"] = self._active_channel
        details["muse_chat_channel_reason"] = self._channel_reason
        details["muse_chat_fallback"] = WEB_CHANNEL
        details["muse_chat_fallback_active"] = (
            self._active_channel == WEB_CHANNEL
        )
        details["muse_chat_fallback_degraded"] = bool(
            fallback_health.get("muse_backend_degraded", False)
            or not self._fallback.connected
        )
        details["muse_chat_fallback_auth_state"] = str(
            fallback_health.get("muse_auth_state", "unknown")
        )
        details["muse_chat_fallback_session"] = bool(self._fallback.connected)
        details["muse_chat_primary_status"] = str(
            primary_health.get("muse_status")
            or getattr(self._primary, "status", "unknown")
        )
        details["muse_chat_primary_degraded"] = not self._primary.connected
        details["muse_chat_primary_last_failure_stage"] = primary_health.get(
            "muse_last_failure_stage"
        )
        details["muse_chat_primary_last_failure_status"] = primary_health.get(
            "muse_last_failure_status"
        )
        details["muse_chat_primary_next_retry_s"] = primary_health.get(
            "muse_next_retry_s"
        )
        details["muse_chat_fallback_status"] = str(
            fallback_health.get("muse_status")
            or getattr(self._fallback, "status", "unknown")
        )
        details["muse_chat_fallback_last_failure_stage"] = fallback_health.get(
            "muse_last_failure_stage"
        )
        details["muse_chat_fallback_last_failure_status"] = fallback_health.get(
            "muse_last_failure_status"
        )
        details["muse_chat_fallback_next_retry_s"] = fallback_health.get(
            "muse_next_retry_s"
        )
        for source_key, target_key in (
            ("muse_web_last_keepalive_at", "muse_chat_fallback_last_keepalive_at"),
            ("muse_web_retry_delay_s", "muse_chat_fallback_retry_delay_s"),
        ):
            if source_key in fallback_health:
                details[target_key] = fallback_health[source_key]

        details["muse_media_fallback"] = WEB_CHANNEL
        details["muse_media_fallback_degraded"] = details[
            "muse_chat_fallback_degraded"
        ]
        details["muse_media_fallback_auth_state"] = details[
            "muse_chat_fallback_auth_state"
        ]
        details["muse_media_fallback_session"] = details[
            "muse_chat_fallback_session"
        ]
        for source_key, target_key in (
            ("muse_web_last_keepalive_at", "muse_media_fallback_last_keepalive_at"),
            ("muse_web_retry_delay_s", "muse_media_fallback_retry_delay_s"),
        ):
            if source_key in fallback_health:
                details[target_key] = fallback_health[source_key]
        return details
