"""Muse gadget device tools executed inside the bridge process.

The helpers here implement the command semantics exposed by the official
``musegadget`` Linux agent, while the SDK's ``LinkSession`` owns device
registration, framing, and result delivery over the paired Noise connection.
"""

from __future__ import annotations

import base64
import binascii
import contextlib
import errno
import hashlib
import json
import logging
import os
import selectors
import shutil
import signal
import socket
import stat
import subprocess
import threading
import time
from pathlib import Path
from typing import Any, Dict, Mapping, Optional, Tuple

from . import __version__

log = logging.getLogger(__name__)

DEFAULT_TIMEOUT_MS = 120_000
MAX_TIMEOUT_MS = 600_000
MAX_OUTPUT_BYTES = 96 * 1024
MAX_FILE_CHUNK_BYTES = 64 * 1024
PROCESS_DRAIN_GRACE_S = 0.35
PROCESS_KILL_GRACE_S = 2.0
READ_SLICE_S = 0.05
SAFE_PATH = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
TOOL_NAMES = frozenset({"system.run", "file.read", "file.write", "device.health"})

_NO_HARD_LINK_ERRNOS = frozenset(
    {
        errno.EPERM,
        errno.EMLINK,
        errno.ENOSYS,
        errno.ENOTSUP,
        errno.EOPNOTSUPP,
    }
)


class DeviceToolError(ValueError):
    pass


def _error(message: str) -> Dict[str, Any]:
    return {"ok": False, "error": message}


def _require_absolute_path(value: Any) -> str:
    if not isinstance(value, str) or not os.path.isabs(value):
        raise DeviceToolError("path must be an absolute path")
    name = os.path.basename(value)
    if not name or name in {".", ".."}:
        raise DeviceToolError("path must name a file")
    return value


def _integer(
    value: Any,
    name: str,
    *,
    default: Optional[int] = None,
    minimum: Optional[int] = None,
) -> int:
    if value is None:
        if default is None:
            raise DeviceToolError(f"{name} is required")
        return default
    if isinstance(value, bool) or not isinstance(value, int):
        raise DeviceToolError(f"{name} must be an integer")
    if minimum is not None and value < minimum:
        raise DeviceToolError(f"{name} must be >= {minimum}")
    return value


def _boolean(value: Any, name: str, *, default: bool) -> bool:
    if value is None:
        return default
    if not isinstance(value, bool):
        raise DeviceToolError(f"{name} must be a boolean")
    return value


def _sha256_digest(path: str) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _partial_path(path: str) -> str:
    directory = os.path.dirname(path)
    tag = hashlib.sha256(os.fsencode(path)).hexdigest()[:32]
    return os.path.join(directory, f".wmb-{tag}.part")


def _open_no_follow(
    path: str,
    flags: int,
    mode: Optional[int] = None,
) -> int:
    no_follow = getattr(os, "O_NOFOLLOW", 0)
    if mode is None:
        return os.open(path, flags | no_follow)
    return os.open(path, flags | no_follow, mode)


def _publish_without_replace(partial: str, destination: str) -> None:
    """Publish ``partial`` without overwriting an existing destination."""

    try:
        os.link(partial, destination, follow_symlinks=False)
    except FileExistsError:
        raise DeviceToolError("file exists and overwrite is false") from None
    except OSError as exc:
        if exc.errno not in _NO_HARD_LINK_ERRNOS:
            raise
    else:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(partial)
        return

    reserve_flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    descriptor = _open_no_follow(destination, reserve_flags, 0o600)
    try:
        reserved = os.fstat(descriptor)
    finally:
        os.close(descriptor)
    try:
        os.replace(partial, destination)
    except BaseException:
        with contextlib.suppress(OSError):
            current = os.lstat(destination)
            if (current.st_dev, current.st_ino) == (
                reserved.st_dev,
                reserved.st_ino,
            ):
                os.unlink(destination)
        raise


def _clip_output(
    data: bytes,
    *,
    already_truncated: bool,
    limit: int,
) -> Tuple[str, bool]:
    truncated = already_truncated or len(data) > limit
    text = data[:limit].decode("utf-8", errors="replace")

    def encoded_size(candidate: str) -> int:
        return len(json.dumps(candidate, ensure_ascii=True)) - 2

    if encoded_size(text) <= limit:
        return text, truncated

    low = 0
    high = len(text)
    while low < high:
        middle = (low + high + 1) // 2
        if encoded_size(text[:middle]) <= limit:
            low = middle
        else:
            high = middle - 1
    return text[:low], True


def _ensure_workdir(workdir: Path) -> Path:
    try:
        workdir.mkdir(parents=True, exist_ok=True, mode=0o700)
    except OSError as exc:
        raise DeviceToolError(
            f"working directory is unavailable ({type(exc).__name__})"
        ) from exc
    if not workdir.is_dir():
        raise DeviceToolError("working directory is not a directory")
    return workdir


def _shell_environment() -> Dict[str, str]:
    home = os.environ.get("HOME") or str(Path.home())
    user = os.environ.get("USER") or os.environ.get("LOGNAME") or "bridge"
    environment = {
        "HOME": home,
        "USER": user,
        "LOGNAME": user,
        "PATH": os.environ.get("PATH") or SAFE_PATH,
        "LANG": os.environ.get("LANG") or "C.UTF-8",
    }
    for name in ("LC_ALL", "TERM", "TZ"):
        value = os.environ.get(name)
        if value:
            environment[name] = value
    return environment


def _kill_process_group(process: subprocess.Popen) -> None:
    with contextlib.suppress(ProcessLookupError, PermissionError):
        os.killpg(process.pid, signal.SIGKILL)
    if process.poll() is None:
        with contextlib.suppress(ProcessLookupError):
            process.kill()


def _run_bounded_process(
    argv: list[str],
    *,
    cwd: Path,
    timeout_s: float,
    output_limit: int,
) -> Tuple[bytes, bytes, int, bool, bool, bool]:
    """Run a process and drain output without retaining unbounded data."""

    process = subprocess.Popen(
        argv,
        cwd=str(cwd),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        bufsize=0,
        env=_shell_environment(),
        start_new_session=True,
        close_fds=True,
    )
    selector = selectors.DefaultSelector()
    buffers: Dict[int, bytearray] = {}
    truncated: Dict[int, bool] = {}
    pipes = [pipe for pipe in (process.stdout, process.stderr) if pipe is not None]
    try:
        for pipe in pipes:
            descriptor = pipe.fileno()
            os.set_blocking(descriptor, False)
            selector.register(pipe, selectors.EVENT_READ)
            buffers[descriptor] = bytearray()
            truncated[descriptor] = False
    except BaseException:
        _kill_process_group(process)
        with contextlib.suppress(subprocess.TimeoutExpired):
            process.wait(timeout=PROCESS_KILL_GRACE_S)
        selector.close()
        for pipe in pipes:
            with contextlib.suppress(OSError):
                pipe.close()
        raise

    def read_ready(pipe: Any) -> None:
        descriptor = pipe.fileno()
        kept = buffers[descriptor]
        while True:
            try:
                chunk = os.read(descriptor, 65536)
            except BlockingIOError:
                return
            except OSError:
                with contextlib.suppress(Exception):
                    selector.unregister(pipe)
                return
            if not chunk:
                with contextlib.suppress(Exception):
                    selector.unregister(pipe)
                return
            room = max(0, output_limit + 1 - len(kept))
            if room:
                kept.extend(chunk[:room])
            if len(chunk) > room:
                truncated[descriptor] = True

    def drain_once(wait_s: float) -> None:
        try:
            events = selector.select(wait_s)
        except InterruptedError:
            return
        for key, _ in events:
            read_ready(key.fileobj)

    timed_out = False
    exit_code = -1
    deadline = time.monotonic() + timeout_s
    try:
        while True:
            drain_once(0)
            return_code = process.poll()
            if return_code is not None:
                exit_code = return_code
                break
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                timed_out = True
                _kill_process_group(process)
                with contextlib.suppress(subprocess.TimeoutExpired):
                    process.wait(timeout=PROCESS_KILL_GRACE_S)
                exit_code = process.returncode if process.returncode is not None else -9
                break
            wait_s = min(READ_SLICE_S, remaining)
            if selector.get_map():
                drain_once(wait_s)
            else:
                time.sleep(wait_s)

        drain_deadline = time.monotonic() + PROCESS_DRAIN_GRACE_S
        while selector.get_map() and time.monotonic() < drain_deadline:
            drain_once(
                min(
                    READ_SLICE_S,
                    max(0.0, drain_deadline - time.monotonic()),
                )
            )

        stdout_pipe, stderr_pipe = process.stdout, process.stderr
        stdout_fd = stdout_pipe.fileno() if stdout_pipe is not None else -1
        stderr_fd = stderr_pipe.fileno() if stderr_pipe is not None else -1
        return (
            bytes(buffers.get(stdout_fd, b"")),
            bytes(buffers.get(stderr_fd, b"")),
            exit_code,
            timed_out,
            truncated.get(stdout_fd, False),
            truncated.get(stderr_fd, False),
        )
    finally:
        if process.poll() is None:
            _kill_process_group(process)
            with contextlib.suppress(subprocess.TimeoutExpired):
                process.wait(timeout=PROCESS_KILL_GRACE_S)
        selector.close()
        for pipe in pipes:
            with contextlib.suppress(OSError):
                pipe.close()


def collect_device_health(workdir: Path) -> Dict[str, Any]:
    health: Dict[str, Any] = {
        "version": __version__,
        "hostname": socket.gethostname(),
    }
    try:
        uptime = Path("/proc/uptime").read_text(encoding="ascii").split()[0]
        health["uptime_s"] = int(float(uptime))
    except (OSError, ValueError, IndexError):
        pass
    try:
        health["load"] = [round(value, 2) for value in os.getloadavg()]
    except OSError:
        pass
    try:
        memory: Dict[str, int] = {}
        for line in Path("/proc/meminfo").read_text(encoding="ascii").splitlines():
            if line.startswith("MemTotal:"):
                memory["total"] = int(line.split()[1]) // 1024
            elif line.startswith("MemAvailable:"):
                memory["available"] = int(line.split()[1]) // 1024
        if memory:
            health["memory_mb"] = memory
    except (OSError, ValueError, IndexError):
        pass
    try:
        disk = shutil.disk_usage(str(workdir if workdir.exists() else "/"))
        health["disk_gb"] = {
            "total": round(disk.total / 1e9, 1),
            "free": round(disk.free / 1e9, 1),
        }
    except OSError:
        pass
    try:
        temperature = Path("/sys/class/thermal/thermal_zone0/temp").read_text(
            encoding="ascii"
        )
        health["temperature_c"] = int(temperature.strip()) / 1000
    except (OSError, ValueError):
        pass
    try:
        health["model"] = (
            Path("/proc/device-tree/model")
            .read_text(encoding="utf-8", errors="replace")
            .strip("\x00\n")
        )
    except OSError:
        pass
    return health


class DeviceToolExecutor:
    """Synchronous executor matching ``musegadget.LinkSession.run_command``."""

    def __init__(
        self,
        *,
        workdir: Path,
        timeout_ms: int = DEFAULT_TIMEOUT_MS,
        output_bytes: int = MAX_OUTPUT_BYTES,
    ) -> None:
        if isinstance(timeout_ms, bool) or not 1 <= timeout_ms <= MAX_TIMEOUT_MS:
            raise ValueError(f"device tool timeout must be 1..{MAX_TIMEOUT_MS} ms")
        if isinstance(output_bytes, bool) or not 1 <= output_bytes <= MAX_OUTPUT_BYTES:
            raise ValueError(
                f"device tool output limit must be 1..{MAX_OUTPUT_BYTES} bytes"
            )
        self.workdir = _ensure_workdir(
            Path(workdir).expanduser().resolve(strict=False)
        )
        self.timeout_ms = int(timeout_ms)
        self.output_bytes = int(output_bytes)
        current_umask = os.umask(0)
        os.umask(current_umask)
        self._new_file_mode = 0o644 & ~current_umask
        self._write_lock = threading.Lock()

    def specs(self) -> Dict[str, Dict[str, Any]]:
        return {
            "system.run": {
                "description": (
                    "Run a shell command with bash and return stdout, stderr, "
                    "and its exit code. Large output is bounded per stream."
                ),
                "required": {
                    "command": {
                        "type": "string",
                        "description": "Shell command line to execute.",
                    }
                },
                "optional": {
                    "cwd": {
                        "type": "string",
                        "description": (
                            "Working directory; relative paths use the configured "
                            "device-tools workspace."
                        ),
                    },
                    "timeout_ms": {
                        "type": "integer",
                        "description": (
                            f"Execution time limit up to {self.timeout_ms} ms."
                        ),
                    },
                },
                "timeout_ms": self.timeout_ms + 5000,
            },
            "file.read": {
                "description": (
                    "Read a file in base64-encoded chunks of at most 64 KiB. "
                    "Use next_offset until eof is true."
                ),
                "required": {
                    "path": {
                        "type": "string",
                        "description": "Absolute path of the file to read.",
                    }
                },
                "optional": {
                    "offset": {
                        "type": "integer",
                        "description": "Byte offset; defaults to 0.",
                    },
                    "limit": {
                        "type": "integer",
                        "description": "Maximum bytes to return, capped at 65536.",
                    },
                },
            },
            "file.write": {
                "description": (
                    "Write a file in ordered base64 chunks of at most 64 KiB. "
                    "Set final=true on the last chunk; publication is atomic "
                    "and verifies sha256 when supplied."
                ),
                "required": {
                    "path": {
                        "type": "string",
                        "description": "Absolute destination path.",
                    },
                    "data_b64": {
                        "type": "string",
                        "description": "Base64-encoded bytes for this chunk.",
                    },
                },
                "optional": {
                    "offset": {
                        "type": "integer",
                        "description": "Byte offset; start at 0.",
                    },
                    "final": {
                        "type": "boolean",
                        "description": "True when this is the last chunk.",
                    },
                    "sha256": {
                        "type": "string",
                        "description": "Hex SHA-256 of the complete file.",
                    },
                    "create_parents": {
                        "type": "boolean",
                        "description": "Create missing parent directories.",
                    },
                    "overwrite": {
                        "type": "boolean",
                        "description": "Whether an existing destination may be replaced.",
                    },
                },
            },
            "device.health": {
                "description": "Report host uptime, load, memory, disk, and software version.",
                "required": {},
                "optional": {},
            },
        }

    def run(
        self,
        command: str,
        params: Dict[str, Any],
        timeout_ms: Optional[int] = None,
    ) -> Dict[str, Any]:
        started = time.monotonic()
        safe_tool = (
            command
            if isinstance(command, str) and command in TOOL_NAMES
            else "unknown"
        )
        result: Dict[str, Any]
        try:
            if not isinstance(command, str) or not command:
                raise DeviceToolError("command must be a non-empty string")
            if not isinstance(params, Mapping):
                raise DeviceToolError("params must be an object")
            if command == "system.run":
                payload = self._system_run(params, timeout_ms)
            elif command == "file.read":
                payload = self._file_read(params)
            elif command == "file.write":
                payload = self._file_write(params)
            elif command == "device.health":
                payload = collect_device_health(self.workdir)
            else:
                raise DeviceToolError("unsupported command")
            result = {"ok": True, "payload": payload}
        except DeviceToolError as exc:
            result = _error(str(exc))
        except OSError as exc:
            result = _error(f"{type(exc).__name__}: {exc.strerror or 'operation failed'}")
        except Exception as exc:
            result = _error(f"internal error ({type(exc).__name__})")

        payload = result.get("payload")
        exit_code = (
            payload.get("exit_code")
            if isinstance(payload, dict) and isinstance(payload.get("exit_code"), int)
            else None
        )
        timed_out = (
            bool(payload.get("timed_out"))
            if isinstance(payload, dict)
            else False
        )
        truncated = (
            bool(payload.get("truncated"))
            if isinstance(payload, dict)
            else False
        )
        log.info(
            "device tool finished (tool=%s, ok=%s, duration_ms=%d, "
            "exit_code=%s, timed_out=%s, truncated=%s)",
            safe_tool,
            result.get("ok") is True,
            int((time.monotonic() - started) * 1000),
            exit_code,
            timed_out,
            truncated,
        )
        return result

    def _system_run(
        self,
        params: Mapping[str, Any],
        timeout_ms: Optional[int],
    ) -> Dict[str, Any]:
        command = params.get("command")
        if not isinstance(command, str) or not command.strip():
            raise DeviceToolError("command is required")
        requested_timeout = _integer(
            params.get("timeout_ms"),
            "timeout_ms",
            minimum=1,
        ) if params.get("timeout_ms") is not None else None
        if timeout_ms is not None:
            _integer(timeout_ms, "timeout_ms", minimum=1)
        effective_timeout_ms = min(
            requested_timeout or timeout_ms or self.timeout_ms,
            self.timeout_ms,
        )
        raw_cwd = params.get("cwd")
        if raw_cwd is None or raw_cwd == "":
            cwd = self.workdir
        elif isinstance(raw_cwd, str):
            candidate = Path(raw_cwd)
            cwd = candidate if candidate.is_absolute() else self.workdir / candidate
        else:
            raise DeviceToolError("cwd must be a string")
        if not cwd.is_dir():
            raise DeviceToolError("working directory is unavailable")
        cwd = cwd.resolve()

        started = time.monotonic()
        try:
            stdout, stderr, exit_code, timed_out, stdout_cut, stderr_cut = (
                _run_bounded_process(
                    ["/bin/bash", "-c", command],
                    cwd=cwd,
                    timeout_s=effective_timeout_ms / 1000.0,
                    output_limit=self.output_bytes,
                )
            )
        except OSError as exc:
            raise DeviceToolError(
                f"could not start command ({type(exc).__name__})"
            ) from exc

        stdout_text, stdout_trimmed = _clip_output(
            stdout,
            already_truncated=stdout_cut,
            limit=self.output_bytes,
        )
        stderr_text, stderr_trimmed = _clip_output(
            stderr,
            already_truncated=stderr_cut,
            limit=self.output_bytes,
        )
        return {
            "stdout": stdout_text,
            "stderr": stderr_text,
            "exit_code": exit_code,
            "timed_out": timed_out,
            "truncated": stdout_trimmed or stderr_trimmed,
            "duration_ms": int((time.monotonic() - started) * 1000),
        }

    def _file_read(self, params: Mapping[str, Any]) -> Dict[str, Any]:
        path = _require_absolute_path(params.get("path"))
        offset = _integer(params.get("offset"), "offset", default=0, minimum=0)
        limit = _integer(
            params.get("limit"),
            "limit",
            default=MAX_FILE_CHUNK_BYTES,
            minimum=1,
        )
        limit = min(limit, MAX_FILE_CHUNK_BYTES)
        with open(path, "rb") as handle:
            size = os.fstat(handle.fileno()).st_size
            handle.seek(offset)
            data = handle.read(limit + 1)
        eof = len(data) <= limit
        data = data[:limit]
        return {
            "path": path,
            "size": size,
            "offset": offset,
            "next_offset": offset + len(data),
            "eof": eof,
            "data_b64": base64.b64encode(data).decode("ascii"),
        }

    def _file_write(self, params: Mapping[str, Any]) -> Dict[str, Any]:
        path = _require_absolute_path(params.get("path"))
        encoded = params.get("data_b64")
        if not isinstance(encoded, str):
            raise DeviceToolError("data_b64 must be a string")
        try:
            data = base64.b64decode(encoded, validate=True)
        except (binascii.Error, ValueError):
            raise DeviceToolError("data_b64 is not valid base64") from None
        if len(data) > MAX_FILE_CHUNK_BYTES:
            raise DeviceToolError(
                f"chunk larger than {MAX_FILE_CHUNK_BYTES} bytes"
            )
        offset = _integer(params.get("offset"), "offset", default=0, minimum=0)
        final = _boolean(params.get("final"), "final", default=False)
        create_parents = _boolean(
            params.get("create_parents"),
            "create_parents",
            default=False,
        )
        overwrite = _boolean(params.get("overwrite"), "overwrite", default=True)
        expected = params.get("sha256")
        if expected is not None and not isinstance(expected, str):
            raise DeviceToolError("sha256 must be a string")
        if isinstance(expected, str):
            expected = expected.strip().lower()
            if expected and (
                len(expected) != 64
                or any(character not in "0123456789abcdef" for character in expected)
            ):
                raise DeviceToolError("sha256 must be a 64-character hex digest")

        with self._write_lock:
            partial = _partial_path(path)
            if offset == 0:
                if create_parents:
                    os.makedirs(os.path.dirname(path), exist_ok=True)
                flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC
                descriptor = _open_no_follow(partial, flags, 0o600)
                os.fchmod(descriptor, 0o600)
            else:
                try:
                    descriptor = _open_no_follow(partial, os.O_WRONLY)
                except FileNotFoundError:
                    raise DeviceToolError(
                        "no write in progress; start at offset 0"
                    ) from None
            try:
                current = os.lseek(descriptor, 0, os.SEEK_END)
                if current != offset:
                    raise DeviceToolError(
                        f"expected offset {current}, got {offset}"
                    )
                view = memoryview(data)
                while view:
                    written = os.write(descriptor, view)
                    view = view[written:]
                size = os.fstat(descriptor).st_size
            finally:
                os.close(descriptor)

            if not final:
                return {
                    "path": path,
                    "received": size,
                    "complete": False,
                }

            try:
                digest = _sha256_digest(partial)
                if expected and expected != digest:
                    raise DeviceToolError("sha256 mismatch; write discarded")
                try:
                    existing = os.stat(path)
                    mode = (
                        stat.S_IMODE(existing.st_mode) & 0o777
                        if stat.S_ISREG(existing.st_mode)
                        else self._new_file_mode
                    )
                except OSError:
                    mode = self._new_file_mode
                os.chmod(partial, mode)
                if overwrite:
                    os.replace(partial, path)
                else:
                    _publish_without_replace(partial, path)
            except DeviceToolError:
                with contextlib.suppress(FileNotFoundError):
                    os.unlink(partial)
                raise
            except OSError:
                with contextlib.suppress(FileNotFoundError):
                    os.unlink(partial)
                raise
            return {
                "path": path,
                "size": size,
                "sha256": digest,
                "complete": True,
            }
