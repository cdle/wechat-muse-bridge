"""Command line entry points."""

from __future__ import annotations

import argparse
import asyncio
import sys
import time
from pathlib import Path
from typing import List, Optional

from . import __version__
from .config import Settings
from .ilink_client import (
    IlinkApi,
    IlinkSession,
    load_ilink_session,
    login_with_qr,
)
from .logging_setup import configure_logging
from .muse_client import MuseCredentialsError, load_credentials
from .pairing import pair_muse
from .runtime import run_service
from .storage import read_json


def _credentials_dir(settings: Settings) -> Path:
    return settings.muse_credentials_dir


def _cmd_run(args: argparse.Namespace) -> int:
    settings = Settings.from_env()
    return asyncio.run(run_service(settings))


def _cmd_login(args: argparse.Namespace) -> int:
    settings = Settings.from_env()
    settings.ensure_directories()
    configure_logging(settings)

    async def perform() -> IlinkSession:
        api = IlinkApi(base_url=settings.wechat_api_base_url)
        try:
            return await login_with_qr(
                api=api,
                state_dir=settings.state_dir,
                timeout_s=args.timeout,
            )
        finally:
            await api.close()

    session = asyncio.run(perform())
    print(f"微信登录成功：bot_id={session.bot_id}")
    if session.suggested_owner_id:
        print(
            "请把登录微信的 iLink 用户 ID 写入 WECHAT_OWNER_IDS："
            f"{session.suggested_owner_id}"
        )
    else:
        print("登录响应未返回 ilink_user_id；请从消息事件中确认主人 ID 后设置 WECHAT_OWNER_IDS。")
    return 0


def _cmd_pair(args: argparse.Namespace) -> int:
    settings = Settings.from_env()
    if settings.muse_backend == "web":
        print(
            "当前 MUSE_BACKEND=web，不需要蓝牙配对；"
            "请从 muse.ai 导出 cookies 并按 README 配置。"
        )
        return 2
    summary = pair_muse(
        _credentials_dir(settings),
        force=args.force,
    )
    print(summary.message)
    if summary.paired:
        try:
            creds = load_credentials(_credentials_dir(settings))
            print(f"Muse 设备 ID：{creds.device_id}")
        except MuseCredentialsError:
            print("配对文件尚未通过本地校验，请检查凭据目录。")
            return 1
        return 0
    return 1 if summary.outcome not in {"already_paired"} else 0


def _cmd_doctor(args: argparse.Namespace) -> int:
    try:
        settings = Settings.from_env()
    except ValueError as exc:
        print(f"配置错误：{exc}")
        return 2
    settings.ensure_directories()
    print(f"wechat-muse-bridge {__version__}")
    print(f"状态目录：{settings.state_dir}")
    print(f"Muse 后端：{settings.muse_backend}")
    print(f"Muse 会话 ID：{settings.muse_session_id}")
    print(f"主人白名单数量：{len(settings.wechat_owner_ids)}")
    session = load_ilink_session(settings.state_dir)
    print(f"微信登录态：{'已保存' if session else '缺失'}")
    if settings.uses_muse_gadget:
        try:
            credentials = load_credentials(settings.muse_credentials_dir)
            print(f"Muse 凭据：已保存（设备 {credentials.device_id}）")
        except MuseCredentialsError as exc:
            print(f"Muse 凭据：不可用（{exc}）")
        print(f"Muse 凭据目录：{settings.muse_credentials_dir}")
    if settings.uses_muse_web:
        try:
            cookie_stat = settings.muse_web_cookie_file.stat()
            private = (cookie_stat.st_mode & 0o077) == 0
            print(
                "Muse 网页 cookies：存在"
                f"（权限 {'600/私有' if private else '过宽，建议 chmod 600'}）"
            )
        except OSError:
            print("Muse 网页 cookies：缺失，请从 muse.ai 导出")
        print(f"Muse web cookies 文件：{settings.muse_web_cookie_file}")
    print(f"安全文件根数量：{1 + len(settings.file_allowed_dirs)}")
    print(f"本地推送：{settings.push_host}:{settings.push_port}")
    print(
        "MCP："
        f"{'开启' if settings.mcp_enabled else '关闭'}"
        f"（{settings.mcp_host}:{settings.mcp_port}，"
        f"token {'已配置' if settings.mcp_token else '未配置'}）"
    )
    print(f"STT：{'开启' if settings.stt_enabled else '关闭'}")
    if not settings.device_tools_enabled:
        print("设备工具：关闭")
    elif settings.uses_muse_gadget:
        print(
            "设备工具：开启"
            f"（工作目录 {settings.device_workspace_dir}，"
            f"超时 {settings.device_tools_timeout_ms} ms，"
            f"每流输出上限 {settings.device_tools_output_bytes} bytes）"
        )
    else:
        print("设备工具：配置为开启，但纯 web 模式永不注册设备工具")
    if not settings.wechat_owner_ids:
        print("警告：WECHAT_OWNER_IDS 为空，run 会拒绝启动。")
    return 0


def _cmd_healthcheck(args: argparse.Namespace) -> int:
    settings = Settings.from_env()
    path = settings.state_dir / "heartbeat.json"
    value = read_json(path, None)
    if not isinstance(value, dict):
        return 1
    timestamp = value.get("timestamp")
    if not isinstance(timestamp, (int, float)):
        return 1
    age = time.time() - float(timestamp)
    if age < -30 or age > args.max_age:
        return 1
    return 0 if value.get("ok") is True else 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="wechat-muse-bridge",
        description="WeChat iLink <-> Muse bridge",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    run_parser = subparsers.add_parser("run", help="run the bridge service")
    run_parser.set_defaults(handler=_cmd_run)

    login_parser = subparsers.add_parser("login", help="scan a WeChat QR code")
    login_parser.add_argument("--timeout", type=float, default=480.0)
    login_parser.set_defaults(handler=_cmd_login)

    pair_parser = subparsers.add_parser(
        "pair",
        help="pair a new Muse device over BlueZ/D-Bus",
    )
    pair_parser.add_argument(
        "--force",
        action="store_true",
        help="replace an existing pairing in the configured credentials directory",
    )
    pair_parser.set_defaults(handler=_cmd_pair)

    doctor_parser = subparsers.add_parser("doctor", help="check local configuration")
    doctor_parser.set_defaults(handler=_cmd_doctor)

    health_parser = subparsers.add_parser("healthcheck", help="check heartbeat file")
    health_parser.add_argument("--max-age", type=float, default=90.0)
    health_parser.set_defaults(handler=_cmd_healthcheck)
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return int(args.handler(args))
    except KeyboardInterrupt:
        return 130
    except (ValueError, MuseCredentialsError) as exc:
        print(f"错误：{exc}", file=sys.stderr)
        return 2
    except Exception as exc:
        print(f"失败：{type(exc).__name__}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

