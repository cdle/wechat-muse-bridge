# wechat-muse-bridge

[English](README.md) | **简体中文**

`wechat-muse-bridge` 是一个单进程 Python `asyncio` 桥，用来连接微信 iLink 与一个固定的 Muse 会话。微信消息会作为原生用户消息进入 Muse，Muse 的回复会回传到微信；Muse App 与微信共享同一份会话记录。

项目支持三种 Muse 身份模式：

| 模式 | 适合谁 | 身份来源 |
|---|---|---|
| `web` | 大多数用户；无需蓝牙 | 从浏览器导出的 `muse.ai` cookies |
| `dual` | 已有 gadget，希望在通道异常时聊天和生成媒体都能自动兜底 | gadget 主通道 + cookies 聊天与媒体兜底 |
| `gadget` | 更愿意使用官方设备配对 | 官方 Muse gadget 配对凭据 |

这是非官方社区项目，与腾讯或 Meta 没有隶属或背书关系。Muse 网页接口和微信 iLink 行为可能变化。

> **安全优先：** `cookies-muse.txt` 等同 Muse 账号的完整登录权限。微信登录态和 gadget 配对凭据同样敏感。任何时候都不要提交、粘贴、公开或分享这些文件或值。本仓库不包含任何真实凭据。

## 小白快速开始：网页 cookies 模式（无需蓝牙）

这是新用户最短的上手路径。只需要 Docker 和浏览器里的 `muse.ai` 登录态，不需要蓝牙、BlueZ 或 Muse 设备配对。

### 1. 准备目录

在仓库目录复制示例文件：

```sh
cp .env.example .env
cp compose.example.yaml compose.yaml
mkdir -p data
chmod 700 data
```

`compose.yaml`、`.env` 和 `data/` 下的所有内容都已被 Git 忽略。

### 2. 导出 Muse cookies

1. 在可信浏览器的隐私窗口打开 <https://muse.ai>，完成登录并进入一次对话，确认页面已加载当前 VM。
2. 安装可信的本地 Netscape cookies 导出扩展，例如 “Get cookies.txt LOCALLY”。安装前核对扩展来源和权限，不要使用会把 cookies 上传到服务器的在线转换网站。
3. 导出当前 `muse.ai` cookies。只保留这些域名：
   - `muse.ai`、`.muse.ai`
   - `hatch.metaaivm.com`、`.hatch.metaaivm.com`

   保留 7 个制表符分隔字段和 `#HttpOnly_` 前缀，不要手工改成 JSON。

   不要为了“统一格式”把所有域名都改成 `.muse.ai TRUE`：域名前没有点的是单主机 cookie，域名前有点的是 Domain cookie；它们在后继删除和子域匹配时语义不同。`__Host-*` 可以按规范自动修复为单主机 cookie，但导出工具一旦压平其他 cookie 的作用域，程序无法反推原始值。若服务端仍拒绝会话，请按浏览器原始形态重新导出。
4. 把文件保存为 `data/cookies-muse.txt`，容器内路径为 `/data/cookies-muse.txt`。文件必须可写，因为桥会轮换即将过期的 cookie。

在普通 Linux 主机上，给默认容器用户读写权限：

```sh
chmod 600 data/cookies-muse.txt
sudo chown -R 10001:10001 data
```

镜像以 UID/GID `10001`（`bridge`）运行。使用 rootless Docker 或自定义 `--user` 时，请按实际用户调整属主。

### 3. 配置 `.env`

至少设置：

```dotenv
BRIDGE_STATE_DIR=/data
MUSE_BACKEND=web
MUSE_SESSION_ID=replace-with-your-muse-session-id
MUSE_WEB_COOKIE_FILE=/data/cookies-muse.txt
MUSE_WEB_KEEPALIVE_S=600
WECHAT_OWNER_IDS=
```

`MUSE_SESSION_ID` 必填，是固定的 Muse 对话 ID；桥不会创建新对话。它本身不是密码，但请把自己的会话元数据视为隐私信息。

微信扫码登录时可以先留空 `WECHAT_OWNER_IDS`。登录命令会打印 iLink 微信用户 ID，再把它填进去。

### 4. 构建、扫码登录微信并启动

把示例 compose 复制成 `compose.yaml` 后执行：

```sh
docker compose build
docker compose run --rm wechat-muse-bridge login
docker compose up -d
docker compose logs -f wechat-muse-bridge
```

用微信扫描终端二维码。登录命令会把微信登录态保存在 `data/wechat/session.json`（权限 `0600`），并输出 `ilink_user_id`。把它填到 `.env` 的 `WECHAT_OWNER_IDS` 后，重新创建服务：

```sh
docker compose up -d --force-recreate
```

用白名单主人的微信发送“你好”。正常路径应看到：

1. 日志显示 `muse_backend=web` 且 Muse 已连接；日志不会打印 cookie 或 token 值。
2. 微信收到回复，Muse App 的同一固定会话里也能看到相同的用户/助手消息。
3. 本地回环健康检查正常：

   ```sh
   curl http://127.0.0.1:8765/health
   ```

4. 经过 600 秒续期周期后，日志出现 `cookies rotated`、`updated_names`、`removed_names` 和 `ignored_removal_names`。不要在日志中搜索或打印 cookie 值。

### 网络与 DNS 注意事项

`compose.example.yaml` 使用 host 网络，让本机提醒/自动化脚本可以访问 `http://127.0.0.1:8765/push`。服务本身仍只监听 `127.0.0.1`，host 网络不会让它暴露到局域网。

如果不需要从宿主机调用 `/push`，也可以使用 bridge 网络。不要发布 8765 端口，主动推送接口有意只允许回环访问。在部分 Docker 网络环境中，内置 DNS 解析可能多等数秒，导致外发 API 和 typing 变慢，应显式设置可靠 DNS：

```yaml
services:
  wechat-muse-bridge:
    build: .
    restart: unless-stopped
    env_file: .env
    volumes:
      - ./data:/data
    dns:
      - 223.5.5.5
      - 1.1.1.1
```

`docker run` 对应添加 `--dns 223.5.5.5 --dns 1.1.1.1`。不要为 `8765` 添加 `-p/ports`。

### Cookie 生命周期与排障

桥只读取 `muse.ai` 与 hatch 域 cookies，检查文件权限，并每 600 秒刷新一次会话。轮换后的 cookies 通过临时文件、`fsync`、`os.replace` 原子写回，保持 `0600` 权限。同一个 cookie 文件只应由一个桥进程写入。

重要日志：

- `Muse web cookies rotated (updated=..., removed=...); updated_names=... removed_names=... removal_headers=... ignored_removal_names=... rejected_headers=...`：列出实际变更名和作用域判断，绝不包含值。
- `Muse web API rejected cookies (endpoint=..., status=..., reason=rejected)`：给出失败端点和 HTTP 状态。正常 401/403 会使 `/health` 显示 `muse_auth_state=rejected`；本地文件缺失或到期显示 `expired`。
- `Set-Cookie ignored (name=..., reason=...)`：桥拒绝了畸形 cookie 更新，例如带 `Domain`、错误 path 或缺 `Secure` 的 `__Host-*`。
- 若出现 `removed_names=hatch_sess`，表示服务端在匹配作用域中明确撤销了会话 cookie。请重新导出；如果反复发生，需要检查 Muse 账号/会话，而不是桥。
- 若 `ignored_removal_names` 反复出现，而且仍发送旧值，通常是导出文件把单主机 cookie 压平成了 `.muse.ai TRUE`。请保留浏览器原始域名重新导出。

浏览器登录过期后，在 `muse.ai` 重新登录并替换 `data/cookies-muse.txt`，保持权限 `0600`。

## 工作原理

```text
微信 iLink getupdates 长轮询
  └─ 主人白名单 / 群消息过滤 / message_id 去重
      └─ 崩溃安全持久队列 queue/pending
          └─ 入站转换：文字、图片、语音、视频、文件、引用
              └─ Muse /chat/stream（固定 session_id，文字 + 图片）

Muse 后端（gadget / web / dual）
  └─ /chat/subscribe（Noise XX over WebSocket）
  └─ gadget/dual 且 DEVICE_TOOLS=on：同一连接上的 /api/gadget/control
      └─ link.register → link.invoke → link.result（system.run/file/health）
  └─ delta.text_append / 最终正文 / presentation / option widget
      └─ dual 模式：gadget 优先；cookie 兜底聊天和 presentation 媒体
      └─ 默认等 message_done 后整条发送
          └─ 超过 iLink 的 2000 字素簇硬上限才拆分

127.0.0.1:8765 /push
  └─ 白名单路径检查 → 缓存 context_token → iLink 文字/媒体发送
```

模块：

- `ilink_client.py`：二维码登录、iLink HTTP/JSON、单活跃长轮询流水线、AES-128-ECB CDN 媒体、主人过滤、持久去重、`context_token`、typing 票据、文字/媒体发送与脱敏耗时日志。
- `muse_client.py`：统一 Muse 会话接口、固定会话发送、NDJSON 事件解码、重连退避、Noise 隧道媒体和 gadget 后端。
- `dual_client.py`：gadget 主聊天选择、cookie 发送/订阅兜底、切换滞回、跨通道隧道媒体兜底，以及活动通道事件去重转发。
- `muse_web.py`：Netscape cookie 解析、`muse.ai` VM 发现、`/api/hatch/token` 与 notary 流程、`hatch-web` Noise 身份、cookie 续期轮换和可选媒体兜底会话。
- `device_tools.py`：为已配对 gadget 连接提供有界 `system.run`、分块 `file.read`/`file.write` 和 `device.health` 执行器。
- `bridge.py`：持久 inbox worker、事件路由、回复分段、选项状态、typing、文件白名单、出站媒体路由与主动推送。
- `media.py`：Pillow 图片压缩、SILK 转 WAV、容器/时长探测、原名存档与安全重名处理；文本抽取和本地 STT helper 保留，但入站视频不转关键帧，文件摘录也不贴入消息。
- `emoji.py`：微信方括号表情短码与 Unicode 双向转换，保护 Markdown 代码。
- `push_server.py`：只绑定回环的 `/health` 与 `/push`。
- `pairing.py`：固定官方 `musegadget` SDK 的 BlueZ/D-Bus 配对包装。

## Muse 三种模式

### `gadget`：官方设备配对

省略 `MUSE_BACKEND` 时默认使用 `gadget`，只读取 BLE 配对产生的凭据，不读取浏览器 cookies。

配对需要一台带蓝牙的 Linux 主机，安装 BlueZ、D-Bus、`python3-dbus` 和 `python3-gi`。运行容器不执行蓝牙配对：先在带蓝牙的主机生成状态目录，再迁移到目标状态卷。

```sh
sudo apt-get install -y bluez python3-dbus python3-gi
python3 -m venv --system-site-packages ~/.venvs/wechat-muse-bridge
~/.venvs/wechat-muse-bridge/bin/pip install .

export BRIDGE_STATE_DIR="$HOME/wmb-state"
export MUSE_CREDENTIALS_DIR="$BRIDGE_STATE_DIR/muse"
export MUSE_SESSION_ID="replace-with-your-muse-session-id"
~/.venvs/wechat-muse-bridge/bin/wechat-muse-bridge pair
```

命令会隐藏输入 SDK token，并通过官方 SDK 广播 `MuseGadgetXXXXXX`。在 Muse App 中选择该设备并确认。成功后包含：

- `identity.json`
- `pairing.json`
- `sdk_token`

只有轮换 SDK token 并替换现有配对时才使用 `pair --force`。把整个 `muse/` 目录复制到目标状态卷，目录权限 `0700`、文件权限 `0600`。不要覆盖其他 gadget 的状态目录。

镜像用户为 UID/GID `10001`。如果挂载卷属主不同，请把私有状态目录授权给 `10001:10001`，或用明确的 `--user` 启动容器。

### `dual`：gadget 主通道 + cookie 聊天和媒体兜底

`dual` 优先使用 gadget 发送消息、订阅事件、接收回复、typing、入站处理、选项和主动推送。浏览器 cookies 是同一 VM、同一固定会话的第二套身份。`DUAL_CHAT_FALLBACK` 默认 `on`；设为 `off` 会恢复旧的“仅媒体兜底”行为。

聊天兜底策略：

- gadget 断开、认证失败，或服务端明确拒绝且确定未送达时，桥改由 cookie `hatch-web` 会话发送；图片同样走 cookie 的 `/chat/stream`。
- 认证类 gadget 错误会立即把订阅事件切到 cookie；其他连接故障持续 5 秒后切换，因此单次几秒内自愈的重连不会触发来回切换。gadget 通过 `/chat/subscribe` 连续稳定 3 秒后自动切回。
- cookie 会话作为常驻备用订阅保持连接，避免故障切换时重新握手和丢失回复。首选通道断开期间由备用通道收到的回复也会及时继续转发，重叠订阅的重复事件会丢弃；持久化的 `outbound_seen` 再按 assistant reply/message ID 认领，确保切换窗口内同一回复不会经两条通道各发一次。
- 发送结果不确定时（例如请求已开始、等待回执期间超时或断线），**绝不**通过另一通道重发。`/chat/stream` 没有文档化的幂等键，盲目重发可能产生两条用户消息；继续使用现有的 ambiguous（不确定）标记和提示。
- 若 VM 本身不可达、两条通道都断开，`connected` 保持 false，持久 inbox 只保留一份待发消息；任一通道恢复后只送达一次。
- cookie 过期或被拒绝只降级兜底能力并显示在健康状态/日志中，不影响 gadget 主连接。任一订阅健康时，包括兜底期间，App 发起的回复仍会转发；typing 继续由微信 iLink 独立续期。
- 设备工具只存在于 gadget 连接上。cookie 聊天兜底期间设备工具不可用，gadget 恢复后重新可用；cookie 客户端不会注册第二个 gadget 身份。

Presentation 媒体沿用双通道规则：对当前 VM 的 `*.metaaivm.com` 地址，桥先通过 gadget 请求规范化的 `/media/...`，失败（如 403）后由同一 VM 的 cookie Noise 会话重试；两边都失败时，`/push` 仍是最后的手动兜底。

同时提供两套身份：

```dotenv
MUSE_BACKEND=dual
DUAL_CHAT_FALLBACK=on
MUSE_CREDENTIALS_DIR=/data/muse
MUSE_WEB_COOKIE_FILE=/data/cookies-muse.txt
MUSE_WEB_KEEPALIVE_S=600
```

健康检查会暴露 `muse_chat_channel`（`gadget` 或 `web`）、`muse_chat_channel_reason`、`muse_chat_fallback_active`，以及单独的兜底降级和认证状态。切换与兜底发送日志只包含通道、原因、结果和异常类型，不记录消息正文、cookie 或 token。

### 模式对比

| 项目 | `gadget` | `web` | `dual` |
|---|---|---|---|
| 前提 | BlueZ/蓝牙与 Muse App 配对 | 浏览器登录并导出 cookies | 两者都准备 |
| 消息/订阅 | gadget | `hatch-web` | gadget 主通道；异常时 cookie 兜底 |
| 生成媒体 | gadget Noise 隧道 | cookie Noise 隧道 | gadget 优先，失败后同一 VM 的 cookie 重试 |
| 设备工具 | 可选开启（`DEVICE_TOOLS=on`） | 永不提供 | 通过 gadget 主通道可选开启 |
| cookie 续期 | 不使用 | 每 600 秒 | 兜底后端每 600 秒 |
| 失效形态 | 设备被移除后需重新配对 | cookie 过期后主后端降级 | gadget 故障走 cookie；两边都断时入站排队；cookie 故障只禁用兜底 |
| 凭据风险 | 设备配对状态 | cookies 等同账号完整权限 | 两套秘密都要保护 |

## 设备工具（仅 gadget / dual）

`DEVICE_TOOLS` 默认**关闭**。在 `MUSE_BACKEND=gadget` 或 `dual` 下开启后，桥会复用现有已配对的 Noise 连接，打开官方 `/api/gadget/control` 流并注册：

- `system.run`：`/bin/bash -c`，返回 stdout/stderr、退出码，支持超时和有界输出
- `file.read`：按绝对路径分块读取，每块最多 64 KiB
- `file.write`：按顺序写分块、原子发布、可选 SHA-256 校验、创建父目录和覆盖控制
- `device.health`：在主机提供时返回运行时间、负载、内存、磁盘和软件版本

不需要重新做蓝牙配对，也不需要第二条连接。纯 `web` 后端即使配置了 `DEVICE_TOOLS=on` 也永不注册设备工具。

| 变量 | 默认 | 用途 |
|---|---|---|
| `DEVICE_TOOLS` | `off` | 开启官方 gadget 控制流和四个工具 |
| `DEVICE_TOOLS_WORKDIR` | `$BRIDGE_STATE_DIR/workspace` | `system.run` 默认工作目录，开启工具时创建 |
| `DEVICE_TOOLS_TIMEOUT_MS` | `120000` | 命令默认及最大超时，最高 `600000` |
| `DEVICE_TOOLS_OUTPUT_BYTES` | `98304` | 每个输出流上限，最高 `98304` |

> **安全警告：** 开启设备工具，等同向已配对的 Muse 账号授予桥进程用户的 shell 和文件访问权。镜像默认以 UID/GID `10001` 运行，因此通常只能访问容器文件系统和挂载卷。该配置**不是**沙箱：`system.run` 可以使用容器可达的任何网络（包括 host 网络），`file.read`/`file.write` 接受该用户权限允许的任意绝对路径。除非明确打算授权，否则不要把凭据、宿主机根目录或 Docker socket 挂进容器。不需要设备控制时保持默认 `off`。

`DEVICE_TOOLS_WORKDIR` 只是默认工作目录，不是 chroot。命令和绝对文件路径可以访问桥用户能访问的任何位置。工具日志只记录工具名、结果状态、耗时、退出码、是否超时和是否截断，不记录命令正文、输出、文件路径或文件内容；工具结果本身会返回给经过认证的 Muse 会话。

运行时镜像已内置 `bash` 和 OpenSSH 客户端（`ssh`）。子进程只接收包含 `HOME`、`PATH` 和区域设置的最小环境；其他宿主机环境变量和宿主机 SSH agent 不会自动继承。要 SSH 到其他机器，请把所需密钥/配置放进挂载的数据卷并让 `HOME` 指向该卷（例如 `HOME=/data`，密钥放 `/data/.ssh/`，目录权限 `0700`、私钥文件 `0600`），或用 `ssh -F <config路径>` 显式传入配置文件。

同一设备身份只能由一个进程注册。开启工具后，本桥会用配对身份占用 `/api/gadget/control`，因此必须先停止使用同一身份运行的独立 `musegadget`，否则两个进程会替换或互踢注册。`DEVICE_TOOLS=off` 时桥不打开控制流，也不会干扰独立的官方 gadget 服务。

## 配置

全部运行时配置来自环境变量。

| 变量 | 默认 | 用途 |
|---|---|---|
| `BRIDGE_STATE_DIR` | `./data`；镜像内 `/data` | 状态、队列、文件和日志根目录，权限 `0700` |
| `MUSE_CREDENTIALS_DIR` | `$BRIDGE_STATE_DIR/muse` | gadget `identity.json`、`pairing.json`、`sdk_token` |
| `MUSE_BACKEND` | `gadget` | `gadget`、`web` 或 `dual` |
| `DUAL_CHAT_FALLBACK` | `on` | 仅 dual：用 cookie 兜底聊天和订阅；`gadget`/`web` 忽略 |
| `MUSE_SESSION_ID` | 无 | **必填**，固定 Muse 对话 ID |
| `MUSE_VM_ID` | 空 | 可选，限定连接某个 VM；否则选默认/第一个 |
| `MUSE_WEB_COOKIE_FILE` | `/data/cookies-muse.txt` | `web` 或 `dual` 使用的 Netscape cookies |
| `MUSE_WEB_KEEPALIVE_S` | `600` | cookie 续期间隔；`0` 关闭后台续期 |
| `DEVICE_TOOLS` | `off` | 仅 gadget/dual：注册官方设备工具，权限敏感 |
| `DEVICE_TOOLS_WORKDIR` | `$BRIDGE_STATE_DIR/workspace` | 默认命令工作目录，不是沙箱 |
| `DEVICE_TOOLS_TIMEOUT_MS` | `120000` | 默认及最大命令超时，最高 `600000` |
| `DEVICE_TOOLS_OUTPUT_BYTES` | `98304` | 每流输出上限，最高 `98304` |
| `WECHAT_OWNER_IDS` | 空 | **必填**，逗号分隔允许使用桥的微信发送者 ID |
| `WECHAT_API_BASE_URL` | `https://ilinkai.weixin.qq.com` | iLink API |
| `WECHAT_CDN_BASE_URL` | `https://novac2c.cdn.weixin.qq.com/c2c` | iLink CDN |
| `PUSH_HOST` | `127.0.0.1` | `/health` 与 `/push` 的回环监听地址 |
| `PUSH_PORT` | `8765` | 本地 HTTP 端口；`0` 关闭服务 |
| `LOG_LEVEL` | `INFO` | `DEBUG`/`INFO`/`WARNING`/`ERROR`/`CRITICAL` |
| `BRIDGE_DEBUG` | `0` | 把完整消息调试信息写入独立 `0600` 日志 |
| `TYPING_INTERVAL_S` | `10` | typing 续期间隔 |
| `TYPING_IDLE_TIMEOUT_S` | `1800` | 无任务活动时 30 分钟 typing 兜底停止 |
| `STREAM_EARLY_SEND_ENABLED` | `0` | 默认关闭：done 后整条发送；开启后按句/段提前发气泡 |
| `STREAM_FLUSH_DELAY_S` | `0.5` | 仅提前模式：时间触发前的等待 |
| `STREAM_FIRST_FLUSH_CHARS` | `80` | 仅提前模式：首段字符上限 |
| `STREAM_FLUSH_CHARS` | `240` | 仅提前模式：后续段字符上限 |
| `STREAM_MIN_FLUSH_CHARS` | `12` | 仅提前模式：时间/字数触发所需最少可见字符 |
| `MAX_INBOUND_FILE_BYTES` | `52428800` | 入站文件大小上限 |
| `MAX_DOWNLOAD_BYTES` | `104857600` | 图片/语音/视频下载上限 |
| `MAX_OUTBOUND_FILE_BYTES` | `104857600` | 出站媒体大小上限 |
| `MAX_EXTRACTED_TEXT_CHARS` | `500` | 兼容保留；入站不把摘录注入消息 |
| `WECHAT_FILE_ALLOWED_DIRS` | 空 | 额外出站文件根，按 `os.pathsep` 分隔 |
| `STT_ENABLED` | `0` | 预留本地 Whisper 开关；不会改写入站消息 |
| `STT_MODEL_PATH` | 空 | 本地 `faster-whisper` 模型目录 |
| `STT_LANGUAGE` | 空 | 可选语言代码 |

复制 `.env.example` 为私有 `.env`。不要提交 `.env`、`cookies-muse.txt`、session 文件、gadget 凭据或 `data/`。

## 消息、媒体与对话行为

- **固定会话**：每条入站消息使用 `MUSE_SESSION_ID`，不会创建新对话。
- **主人白名单**：只有 `WECHAT_OWNER_IDS` 中的发送者可以进入；未知发送者和群消息在轮询阶段丢弃，不下载媒体。
- **持久 inbox**：接收的消息先写入 `queue/pending`。Muse 断线时消息留在磁盘等待，而不是向微信拒收。
- **不自动重发**：Muse 发送一旦开始，超时/断线会记为 `ambiguous` 并不盲目重试。回复投递使用持久 message ID 认领和 `outbound_seen`，重放事件不会重复发送。
- **共享回复转发**：进程首次处理白名单微信消息后会启用共享转发；此后固定会话里由 App 或微信触发的新最终回复都会发到微信，历史重放按 message ID 过滤。
- **typing**：iLink `sendtyping` 控制的是微信上方“正在输入”状态，不产生消息气泡。新主人消息入队后立即点亮，任务活动期间每 10 秒续期；App 发起的用户消息和 agent working/responding/compacting 状态也能触发。最终回复/任务终态/错误会停止。

### 入站媒体

- **文字/图片**：文字原样进入；图片解密后按需用 Pillow 压缩，满足 Muse 单图 2 MiB 和整个请求 4 MiB 上限。
- **语音**：优先使用微信 `voice_item.text`，显示 `[语音] <转写>`；没有微信转写时，把原 SILK 保存到 `files/`，消息只显示 `[语音]`，不注入本地 STT 结果。
- **视频**：完整原文件按实际容器扩展名保存到 `files/`，例如 `video-20261218-213045.mp4`；重名依次加 `-2`、`-3`。消息只显示 `[视频]` 或 `[视频 m:ss]`，不附关键帧、路径、大小或标记。
- **文件**：文件名清洗并受限大小；原文件按原名保存到 `files/`，重名保存为 `jph-2.js`、`jph-3.js`，显示名与实际存档名一致。消息只显示 `[文件] jph.js（40 KB）`，不附路径、原始字节数、摘录或标记。
- **引用**：优先使用 `ref_msg` 内联内容，其次查最近 500 条入站/出站缓存，并支持 `partial_text`/`quotemd5` 校验；无法恢复时发送简短不可用提示，不暴露内部 ID。

### 出站回复与媒体

- **默认一整条气泡**：`delta.text_append` 只累积；`delta.message_done`/`message.assistant` 后发送最终正文。只有超过 iLink 单条 2000 个 Unicode 扩展字素簇硬上限时才拆成最少条数。若更看重首字延迟、不在意多条气泡，可设 `STREAM_EARLY_SEND_ENABLED=1`。
- **选项**：`[[hatch_widget:<id>]]` 渲染为 ①–㊿ 或普通数字；用户回复数字会选择对应原选项文字。
- **文件标记**：回复中的 `[[wechat-file:<path>]]` 会被删除，只允许 `files/`、`WECHAT_FILE_ALLOWED_DIRS` 或显式白名单绝对路径中的普通文件；路径穿越和符号链接逃逸会被拒绝。
- **微信表情短码**：常见 `[强]`、`[发呆]`、`[害羞]`、`[微笑]` 等转换为 Unicode emoji；未知短码、普通标签、Markdown 行内代码和围栏代码块保持原样。
- **presentation 媒体**：递归搜索 `image`/`video`/`audio`/`file` payload 中的 HTTPS URL，优先 original/large，降权 preview/avatar/thumbnail。当前 VM 的 `*.metaaivm.com/media/...` 经 Noise 获取并存到 `files/`；公网 URL 继续经过 HTTPS/SSRF 校验。音频始终按文件发，绝不发语音条。媒体下载在后台任务执行，不阻塞文字回复。
- **媒体失败**：`dual` 下自有 VM 媒体失败会先用同一 VM 的 cookie 通道重试；两条通路都失败时微信静默并记录 `fallback=push`，`/push` 保留为手动兜底。

## 本地推送接口与健康检查

`POST http://127.0.0.1:8765/push` 接受：

```json
{"file":"report.pdf","media_kind":"auto"}
```

也支持 `text`、`owner_id`（必须在 `WECHAT_OWNER_IDS` 内）和 `media_kind`（`auto`/`image`/`video`/`file`）。相对 `file` 以 `$BRIDGE_STATE_DIR/files/` 为根；绝对路径必须在 `files/` 或配置的白名单目录内。`auto` 按扩展名发送图片/视频，`.wav`/`.mp3` 等音频或其余文件按文件 item 发送。文字仍按 2000 字素簇分段，并受同样的文件白名单和大小限制。

响应：

- `200 {"ok":true,"parts":N}`：本次完成的请求数。
- `400`：JSON、参数或路径不合法。
- `409 context_token_missing`：先让主人在微信发一条消息以缓存 token。
- `409 context_token_expired_or_rejected`：iLink 明确拒绝 token；不会改用无 token 兜底。
- `502 delivery_failed_or_unknown`：上传/发送失败或结果不明；接口不会自动重试。

`GET http://127.0.0.1:8765/health` 返回队列、Muse、cookie 兜底和 typing 状态。进程还会每 15 秒原子写 `/data/heartbeat.json`；`wechat-muse-bridge healthcheck --max-age 90` 供镜像健康检查使用。

## Docker 与 ARM64 构建

镜像基于 `python:3.11-slim-bookworm`。运行期系统包是 `ffmpeg`、`ca-certificates` 和 `libgomp1`；`git` 只出现在 wheel 构建阶段。Pillow、cryptography 和 graiax-silkcoder 使用可用的 aarch64 manylinux wheel。构建阶段打 wheel，运行阶段从本地 wheel 离线安装，运行容器内不编译代码。

在 x86_64 主机交叉构建 `linux/arm64` 需要 Docker Buildx 与 QEMU/binfmt：

```sh
docker buildx inspect wmb-arm64 >/dev/null 2>&1 || \
  docker buildx create --name wmb-arm64 --driver docker-container --use --bootstrap

docker buildx build \
  --platform linux/arm64 \
  --build-arg INSTALL_STT=0 \
  -t wechat-muse-bridge:local \
  --load .

docker save wechat-muse-bridge:local | gzip > /tmp/wechat-muse-bridge.tar.gz
```

把镜像压缩包和私有状态目录传到目标 ARM64 主机，再在目标主机加载运行；不要在资源有限的生产目标上重新编译依赖。

使用 host 网络的本地运行示例：

```sh
docker run -d \
  --name wechat-muse-bridge \
  --restart unless-stopped \
  --network host \
  --env-file /secure/path/bridge.env \
  -v /secure/path/state:/data \
  wechat-muse-bridge:local
```

状态卷需要 `wechat/session.json`；`gadget`/`dual` 还需要 `muse/` 配对凭据；`web`/`dual` 还需要可写且权限为 `0600` 的 `cookies-muse.txt`。不需要 `/push` 时可设 `PUSH_PORT=0` 并使用 bridge 网络。健康检查读取 `/data/heartbeat.json`，无需发布端口。

默认镜像不安装 `faster-whisper`。`INSTALL_STT=1` 与 `STT_*` 配置继续保留，但当前入站遵循“微信看到什么就显示什么”的原则，不注入本地转写。

## 开发与测试

支持 Python 3.9+；容器使用 Python 3.11。

```sh
python -m venv .venv
. .venv/bin/activate
python -m pip install -e ".[dev]"
python -m pytest -q
ruff check .
```

测试不访问真实微信或 Muse：HTTP/CDN 使用 `httpx.MockTransport`，Muse 会话使用 fake，固定官方 `musegadget` 的 Noise initiator/responder fixtures 覆盖握手。

## 安全与隐私

- cookies 是 Muse 账号的完整权限。`cookies-muse.txt`、`wechat/session.json`、gadget 文件、`.env` 和 `data/` 都按秘密保管。
- 桥不记录 cookie 或 token 值。默认日志不写消息正文；`BRIDGE_DEBUG=1` 才把完整调试信息写入单独的 `0600` 日志，调试日志同样敏感。
- `/health` 与 `/push` 只绑定回环地址。不要通过反向代理暴露，也不要发布 8765 端口。
- 出站文件只允许 `files/` 和配置的白名单根；路径穿越和符号链接逃逸会被拒绝。
- `DEVICE_TOOLS=on` 会通过已配对 gadget 连接授予桥进程用户的 shell 和绝对路径文件访问权。非必要不要开启，使用最小挂载的非特权容器，并且不要同时运行使用同一身份的第二个 `musegadget`。
- 仓库不包含真实 cookies、token、微信登录态、配对状态或个人对话 ID。

## 已知限制

- web 后端依赖 Muse 网页内部接口。`/api/session`、`/api/hatch/token`、cookie 名称或 `hatch-web` Noise 端点变化都可能导致失败，重新导出 cookies 不能解决协议变化。
- cookie 会话会被过期或撤销，必须从浏览器重新导出；桥无法离线恢复。
- 开启 `dual` 聊天兜底时，cookie 身份会保持一个常驻备用订阅以便立即切换。这是第二条只读 Noise 会话，不会重复转发回复，也不会注册设备工具。
- gadget 与 cookie 两条通道都不可用时（例如 VM 本身停机），微信入站消息会留在持久队列。请求已经发出但回执丢失时，按不确定状态标记，不会跨通道重发，因为协议没有文档化的幂等键。
- 同一个 `cookies-muse.txt` 只应由一个桥进程写入；原子轮换不是多实例分布式锁。
- 真实微信扫码、BLE 配对、Muse 订阅事件字段、生成媒体字段及上游权限会因账号和部署而异，请用自己的账号验收。
- 订阅断开期间 Muse 未重放的回复无法补发；重放事件按 message ID 去重。
- 生成媒体和 `media/outbound/` 不会自动清理，请监控状态卷并按保留策略清理。
- 大于 2 MiB 的动图 GIF 在压缩路径只保留首帧；HEIC/AVIF 取决于 Pillow 解码器。
- 入站文件按原名保存但不贴入消息；Muse 必须用消息中显示的名字读取存档，重名会是 `-2`、`-3`。
- 设备工具按桥进程用户的权限执行，没有额外沙箱账号。`DEVICE_TOOLS_WORKDIR` 不限制 `cwd` 或绝对文件路径，host 网络容器还能访问宿主机可达网络；开启前请核对容器挂载和运行用户。
- 入站文件不附摘录，入站视频不转关键帧；Muse 需要内容时应读取 `files/` 中的原件。
- Muse 发布的 `*.metaaivm.com` 媒体地址通常只在 Noise 隧道内可达。gadget 身份可能收到 403；`dual` 会用同一 VM 的 cookie 身份重试，最后仍可使用 `/push`。
- `context_token` 的服务端 TTL 未公开，桥要求先缓存 token，并把明确拒绝映射为 `409`。
- 一次只支持一个 iLink 机器人登录；多主人白名单只决定谁可以访问同一个固定 Muse 会话。

## 许可证与声明

本项目使用 MIT License，全文见 [`LICENSE`](LICENSE)。第三方组件、参考项目、固定提交与许可证见 [`THIRD_PARTY_NOTICES.md`](THIRD_PARTY_NOTICES.md)。
