"""BlueZ pairing wrapper around the pinned official musegadget implementation."""

from __future__ import annotations

import getpass
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

from .storage import atomic_write_bytes, ensure_private_dir


@dataclass(frozen=True)
class PairingSummary:
    paired: bool
    outcome: str
    message: str


def _ensure_sdk_token(credentials_dir: Path) -> None:
    if os.environ.get("MUSEGADGET_SDK_TOKEN", "").strip():
        return
    token_path = credentials_dir / "sdk_token"
    try:
        if token_path.read_text(encoding="utf-8").strip():
            return
    except FileNotFoundError:
        pass
    token = getpass.getpass("Muse SDK token (input hidden): ").strip()
    if not token:
        raise ValueError("an SDK token is required for pairing")
    atomic_write_bytes(token_path, (token + "\n").encode("utf-8"))


def pair_muse(
    credentials_dir: Path,
    *,
    force: bool = False,
    on_progress: Callable[[str], None] = print,
) -> PairingSummary:
    ensure_private_dir(credentials_dir)
    os.environ["MUSEGADGET_STATE_DIR"] = str(credentials_dir)
    _ensure_sdk_token(credentials_dir)
    try:
        from musegadget.pair import PairOutcome, SetupWindow, pair
    except ModuleNotFoundError as exc:
        if exc.name in {"dbus", "gi"}:
            return PairingSummary(
                paired=False,
                outcome="missing_system_dependencies",
                message=(
                    "BlueZ pairing needs system python3-dbus, python3-gi, and bluez. "
                    "Install them and run with a venv created using --system-site-packages."
                ),
            )
        raise

    def opened(window: SetupWindow) -> None:
        on_progress(
            f"Open the Muse app and add BLE device {window.ble_name}. "
            f"Pairing stays open for {window.timeout_s} seconds."
        )
        if not window.has_sdk_token:
            on_progress("No SDK token was found; pairing may be rejected by Muse.")

    try:
        result = pair(on_open=opened, force=force)
    except Exception as exc:
        return PairingSummary(
            paired=False,
            outcome="pairing_error",
            message=f"Pairing failed ({type(exc).__name__}). Check BlueZ permissions and try again.",
        )
    if result.outcome is PairOutcome.PAIRED:
        return PairingSummary(
            paired=True,
            outcome=result.outcome.value,
            message="Muse pairing completed. The credentials directory is ready to migrate.",
        )
    if result.outcome is PairOutcome.ALREADY_PAIRED:
        return PairingSummary(
            paired=True,
            outcome=result.outcome.value,
            message="A pairing already exists; use --force only to replace it.",
        )
    if result.outcome is PairOutcome.INVALID_SDK_TOKEN:
        return PairingSummary(
            paired=False,
            outcome=result.outcome.value,
            message=result.sdk_token_problem or "The SDK token was rejected.",
        )
    return PairingSummary(
        paired=False,
        outcome=result.outcome.value,
        message="The pairing window closed without a completed pairing.",
    )

