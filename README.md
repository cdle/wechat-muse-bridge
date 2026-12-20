# wechat-muse-bridge

**English** | [简体中文](README.zh-CN.md)

`wechat-muse-bridge` is a single-process Python `asyncio` bridge between WeChat
iLink and a fixed Muse conversation. WeChat messages enter the Muse session as
native user messages, and Muse replies are delivered back to WeChat. The Muse
app and WeChat share the same conversation history.

The bridge supports three Muse identity modes:

| Mode | Best for | Identity |
|---|---|---|
| `web` | Most users; no Bluetooth required | Browser-exported `muse.ai` cookies |
| `dual` | Existing gadget users who want automatic fallback when gadget chat or media is unavailable | Gadget primary, cookies as chat and media fallback |
| `gadget` | Users who prefer official device pairing | Official Muse gadget pairing credentials |

This is an unofficial community project. It is not affiliated with or endorsed
by Tencent or Meta. Muse web endpoints and WeChat iLink behavior can change.

> **Security first:** `cookies-muse.txt` grants the same access as your logged-in
> Muse account. WeChat login state and gadget credentials are equally sensitive.
> Never commit, paste, publish, or share these files or values. This repository
> contains no real credentials.

## Stability principles

This is an open-source project, so stability comes before new features:

- **No silent loss:** when both Muse identities are unavailable, accepted
  WeChat messages stay on disk. The pending queue is bounded
  (`MAX_QUEUE_PENDING`, default 2000); at the limit the bridge pauses
  `getupdates`, rolls back the uncommitted cursor, and waits for capacity
  instead of dropping a batch. In-memory and persistent idempotency stores are
  also bounded. Dual-subscription buffers apply backpressure to their reader
  when full instead of evicting the oldest event.
- **No duplicate execution:** delivery claims are persisted before network I/O.
  A rejected or definitely-unsent request may use the other dual channel; an
  uncertain acknowledgement never triggers an automatic resend.
- **No avoidable flapping:** gadget failure switches chat to cookie immediately,
  while switch-back requires a stable recovery window (default 10 seconds).
  Reconnect and retry loops use exponential backoff with a finite maximum.
- **Observable and reversible:** `/health` exposes the active channel, per
  channel failure stage/status and retry delay, queue limits/counts, backpressure,
  ambiguous deliveries, and outbound backlog. Logs contain safe state fields,
  never message bodies or credentials, and use a bounded rotating file
  (5 MiB × 5); backpressure/switch messages log on transitions rather than every
  poll. `DUAL_CHAT_FALLBACK=off` is the rollback
  switch for dual chat failover; `STREAM_EARLY_SEND_ENABLED=off` and
  `DEVICE_TOOLS=off` remain conservative defaults.

## Quick start: web cookies mode (no Bluetooth)

This is the shortest path for a new user. It needs Docker and a browser session
on `muse.ai`; it does not need Bluetooth, BlueZ, or Muse device pairing.

### 1. Prepare the repository

Use the repository in any directory. Copy the two examples:

```sh
cp .env.example .env
cp compose.example.yaml compose.yaml
mkdir -p data
chmod 700 data
```

`compose.yaml`, `.env`, and everything under `data/` are ignored by Git.

### 2. Export Muse cookies

1. Open <https://muse.ai> in a private window of a trusted browser, sign in, and
   open a conversation once so the current VM is loaded.
2. Install a trustworthy local Netscape cookies exporter, such as
   “Get cookies.txt LOCALLY”. Check the extension's permissions and source. Do
   not use an online converter that uploads cookies to a server.
3. Export the current `muse.ai` cookies. Keep only these domains:
   - `muse.ai`, `.muse.ai`
   - `hatch.metaaivm.com`, `.hatch.metaaivm.com`

   Preserve the 7 tab-separated fields and the `#HttpOnly_` prefix. Do not
   convert the file to JSON.

   Do not “normalize” every line to `.muse.ai TRUE`: cookies without a leading
   dot are single-host cookies, while domain cookies have a leading dot. They
   behave differently when rotated or deleted. The bridge can safely repair the
   `__Host-*` prefix to a single-host cookie, but it cannot reconstruct the
   original scope of other cookies after an export tool has flattened them. If
   the service still rejects the session, export the cookies again without
   rewriting their domains.
4. Save the file as `data/cookies-muse.txt`. The container path is
   `/data/cookies-muse.txt`. The file must be writable because the bridge
   rotates expiring cookies.

On a normal Linux host, give the default container user access:

```sh
chmod 600 data/cookies-muse.txt
sudo chown -R 10001:10001 data
```

The image runs as UID/GID `10001` (`bridge`). If you use rootless Docker or a
custom `--user`, adjust ownership accordingly.

### 3. Configure `.env`

Set at least:

```dotenv
BRIDGE_STATE_DIR=/data
MUSE_BACKEND=web
MUSE_SESSION_ID=replace-with-your-muse-session-id
MUSE_WEB_COOKIE_FILE=/data/cookies-muse.txt
MUSE_WEB_KEEPALIVE_S=600
WECHAT_OWNER_IDS=
```

`MUSE_SESSION_ID` is required. It is the fixed Muse conversation ID that the
bridge sends to and receives from; the bridge never creates a new conversation.
This value is not a secret credential, but treat your own conversation metadata
as private.

Leave `WECHAT_OWNER_IDS` empty only for the QR-login step. The login command
prints the WeChat iLink user ID to put there.

### 4. Build, log in to WeChat, and start

With the example compose file copied to `compose.yaml`:

```sh
docker compose build
docker compose run --rm wechat-muse-bridge login
docker compose up -d
docker compose logs -f wechat-muse-bridge
```

Scan the terminal QR code with WeChat. The login command saves the WeChat
session under `data/wechat/session.json` (mode `0600`) and prints an
`ilink_user_id`. Put that ID in `WECHAT_OWNER_IDS` in `.env`, then recreate the
service if necessary:

```sh
docker compose up -d --force-recreate
```

Send “hello” from the whitelisted WeChat account. A working path should show:

1. `muse_backend=web` and a connected Muse session in the logs; no cookie or
   token values are printed.
2. The reply in WeChat and the same user/assistant messages in the fixed Muse
   conversation.
3. A healthy loopback endpoint:

   ```sh
   curl http://127.0.0.1:8765/health
   ```

4. After the 600-second keepalive window, a log containing `cookies rotated`,
   `updated_names`, `removed_names`, and `ignored_removal_names`. Do not search
   for or print cookie values.

### Networking and DNS

`compose.example.yaml` uses host networking so a local reminder or automation
script can call `http://127.0.0.1:8765/push`. The service itself still binds only
to `127.0.0.1`; host networking does not make it reachable on the LAN.

If `/push` is not needed from the host, bridge networking is also valid. Do not
publish port 8765: the push server is intentionally loopback-only. On Docker
networks where DNS lookups are slow, configure explicit resolvers. Some
deployments have seen multi-second delays in Docker's embedded DNS, which delays
outbound API calls and typing:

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

With `docker run`, the equivalent is `--dns 223.5.5.5 --dns 1.1.1.1`. Do not add
`-p/ports` for `8765`.

### Cookie lifecycle and troubleshooting

The bridge uses only `muse.ai` and hatch cookies, checks file permissions, and
keeps a 600-second session refresh loop. It writes rotated cookies atomically to
the configured file with mode `0600`. Only one bridge process should write a
given cookie file.

During a tunnel outage the web fallback performs a fresh `/api/session`
discovery on every reconnect, so the server may rotate `hatch_vml` roughly once
per reconnect backoff (for example every 60 seconds) rather than once per 600
seconds. These rotations are expected, serialized by the bridge, and written
atomically; they do not by themselves damage the longer-lived session cookie.
A rotation that removes `hatch_sess`, fails to write, or changes
`muse_auth_state` is a real failure and is logged with its purpose and cookie
names.

Important log signals:

- `Muse web cookies rotated (updated=..., removed=...); updated_names=...
  removed_names=... removal_headers=... ignored_removal_names=...
  rejected_headers=...` lists changed names and scope decisions, never values.
- `Muse web API rejected cookies (endpoint=..., status=..., reason=rejected)`
  identifies the failing endpoint and HTTP status. A normal 401/403 makes
  `/health` report `muse_auth_state=rejected`; a missing or locally expired file
  reports `expired`.
- `Set-Cookie ignored (name=..., reason=...)` means the bridge rejected a
  malformed cookie update, for example a `__Host-*` cookie carrying `Domain` or
  an invalid path.
- If `removed_names=hatch_sess` appears, the server explicitly removed the
  session cookie in the matching scope. Re-export fresh cookies; if it repeats,
  the Muse account/session rather than the bridge needs attention.
- If `ignored_removal_names` repeats while an old value is still being sent,
  the export most likely flattened single-host cookies to `.muse.ai TRUE`.
  Re-export without changing cookie domains.

If the browser login expires, sign in at `muse.ai` again and replace
`data/cookies-muse.txt`, keeping mode `0600`.

## How it works

```text
WeChat iLink getupdates long poll
  └─ owner allowlist / group filtering / message_id deduplication
      └─ crash-safe durable queue: queue/pending
          └─ inbound conversion: text, image, voice, video, file, quote
              └─ Muse /chat/stream (fixed session_id, text + images)

Muse backend (gadget / web / dual)
  └─ /chat/subscribe over Noise XX + WebSocket
  └─ gadget/dual + DEVICE_TOOLS=on: /api/gadget/control on the same connection
      └─ link.register → link.invoke → link.result (system.run/file/health)
  └─ delta.text_append / final text / presentation / option widget
      └─ dual mode: gadget first; cookie fallback for chat and presentation media
      └─ default: wait for message_done and send the whole reply
          └─ split only above iLink's 2000-grapheme hard limit

127.0.0.1:8765 /push
  └─ whitelist path check → cached context_token → iLink media/message send
```

Modules:

- `ilink_client.py`: QR login, iLink HTTP/JSON, single-active long-poll
  pipeline, AES-128-ECB CDN media, owner filtering, durable deduplication,
  `context_token`, typing tickets, text/media sending, and sanitized timing
  logs.
- `muse_client.py`: unified Muse session interface, fixed-session sends, NDJSON
  event decoding, reconnect backoff, Noise tunnel media, and the gadget backend.
- `dual_client.py`: gadget-primary chat selection, cookie send/event failover,
  immediate switch when gadget disconnects, cross-channel tunnel media
  fallback, and deduplicated active-channel event delivery.
- `muse_web.py`: Netscape cookie parsing, `muse.ai` account/VM discovery,
  `/api/hatch/token` and notary flow, `hatch-web` Noise identity, cookie
  keepalive/rotation, and the optional media fallback session.
- `device_tools.py`: bounded `system.run`, chunked `file.read`/`file.write`,
  and `device.health` execution for the paired gadget connection.
- `bridge.py`: durable inbox worker, event routing, reply segmentation, option
  state, typing, file allowlists, outbound media routing, and proactive push.
- `media.py`: Pillow image compression, SILK-to-WAV decoding, container/duration
  probing, original-name file storage, and safe duplicate naming. Text
  extraction and local STT helpers remain available, but inbound video is not
  converted to keyframes and file excerpts are not pasted into the conversation.
- `emoji.py`: common WeChat bracketed emoji shortcodes ↔ Unicode emoji, with
  Markdown code protection.
- `push_server.py`: loopback-only `/health` and `/push`.
- `pairing.py`: BlueZ/D-Bus pairing wrapper around the pinned official
  `musegadget` SDK.

### Tunnel diagnostics and VM wake

Every reconnect performs a fresh VM discovery; the bridge does not cache a VM
ID or endpoint across retries. The web backend also retains the discovered
`vm_state` for diagnostics and proactively asks Muse to wake a VM whose state
is neither `RUNNING` nor `DISABLED`.

A WebSocket/Noise upgrade failure is logged with a fixed, non-secret shape:

```text
Muse transport startup failed (backend=web, phase=websocket_upgrade,
host=hatch.metaaivm.com, path=/v1/noise, status=502, outcome=unreachable,
error=InvalidStatus, elapsed_ms=..., discovery_age_ms=..., vm_state=...,
id_prefix=..., wake=...)
```

`phase=websocket_upgrade` with an HTTP status means the hatch gateway answered
the upgrade request; `phase=proxy_connect` and `error=InvalidProxyStatus`
identify an HTTP-proxy CONNECT rejection instead. For gadget sessions the
pinned SDK reports the exact HTTP code in its `could not reach the VM: HTTP
502` line and returns `Outcome.UNREACHABLE`; the bridge adds phase, host, path,
elapsed time, discovery freshness, redacted VM prefix, and wake state without
logging the full VM ID, query string, token, or cookie.

Connection logs identify the role explicitly: `channel=gadget|web` and
`purpose=chat|media`. A chat fallback attempt emits
`Muse web selected VM (... purpose=chat)` / `Muse transport startup failed
(... purpose=chat)`, while the separate media-only fallback emits
`Muse web selected VM (... purpose=media)` and, on failure,
`Muse media tunnel session failed (channel=web, purpose=media, phase=...,
status=...)`. This makes a chat fallback attempt distinguishable from a media
tunnel or keepalive failure.

On an unreachable tunnel (`502`, `503`, or `504`), the bridge performs a
best-effort, rate-limited wake: gadget uses `/vm/wake`, while web uses
`/api/hatch/vm/wake`. There is a 30-second global floor, a 10-minute hold after
401/403/404, and Retry-After handling up to one hour for 429/503. Wake errors
never change device or cookie authentication state. The wake is only an
attempt; if the upstream edge route remains broken, the normal reconnect
backoff, dual fallback, and durable queue behavior remain in effect.

## Muse modes

### `gadget`: official device pairing

`gadget` is the default when `MUSE_BACKEND` is omitted. It uses credentials
created by BLE pairing and does not read browser cookies.

Pairing needs BlueZ, D-Bus, `python3-dbus`, and `python3-gi` on a Linux machine
with Bluetooth. The runtime container does not perform pairing. Pair on a
Bluetooth-capable Linux host, then copy the credential directory to the target
state volume.

```sh
sudo apt-get install -y bluez python3-dbus python3-gi
python3 -m venv --system-site-packages ~/.venvs/wechat-muse-bridge
~/.venvs/wechat-muse-bridge/bin/pip install .

export BRIDGE_STATE_DIR="$HOME/wmb-state"
export MUSE_CREDENTIALS_DIR="$BRIDGE_STATE_DIR/muse"
export MUSE_SESSION_ID="replace-with-your-muse-session-id"
~/.venvs/wechat-muse-bridge/bin/wechat-muse-bridge pair
```

The command prompts for the SDK token without echoing it, then advertises a
`MuseGadgetXXXXXX` device through the official SDK. Select that device in the
Muse app and confirm. The result is:

- `identity.json`
- `pairing.json`
- `sdk_token`

Use `pair --force` only when rotating the SDK token and replacing the existing
pairing. Copy the whole `muse/` directory to the target state volume with mode
`0700` on directories and `0600` on files. Do not overwrite another gadget's
state directory.

The image runs as UID/GID `10001`. If the mounted volume is owned by another
user, make the private state directory writable by `10001:10001` or run the
container with an explicit `--user`.

### `dual`: gadget primary, cookie chat and media fallback

`dual` keeps gadget as the preferred channel for sends, subscriptions, replies,
typing, inbound processing, options, and proactive push. Browser cookies are a
second identity for the same VM and fixed session. `DUAL_CHAT_FALLBACK` defaults
to `on`; setting it to `off` restores the older media-only fallback behavior.

Chat failover works as follows:

- If gadget is disconnected, fails authentication, or explicitly rejects a
  send as not delivered, the bridge sends the message through the cookie
  `hatch-web` session. Images use the same cookie `/chat/stream` path.
- As soon as gadget is not connected (including a 502/503/504 tunnel failure),
  the active chat channel becomes `web` immediately—no failure grace period
  and no inbound message is needed to trigger the switch. Even while the
  cookie session is still reconnecting, health reports `muse_chat_channel=web`
  with `muse_chat_fallback_degraded=true`; once the cookie Noise session
  connects, sends, subscriptions, replies, and typing events use it without
  waiting for gadget. A gadget session that is still in its initial `starting`
  state does not trigger a switch. When gadget reconnects and both channels
  stay on the same VM, the active channel returns to gadget only after gadget
  has remained connected for `DUAL_GADGET_RECOVERY_STABLE_S` (default 10
  seconds). This hysteresis prevents a single reconnect blip from flapping the
  subscription back and forth. During that window sends can still use a healthy
  gadget connection when the preferred cookie connection is unavailable.
- The bridge keeps the cookie session as a standby subscription so failover
  and recovery do not wait for a fresh Noise handshake or lose replies. Events
  received by the standby while the preferred channel was disconnected are
  still drained promptly, while duplicates from overlapping subscriptions are
  discarded. A persisted `outbound_seen` claim on the assistant reply/message
  ID (`assistant:<id>`, 2000-record bound) prevents a reply seen during the
  switch window or after a container restart from being delivered twice.
  Delivery state moves through `claimed`/`sending`/`sent`/`ambiguous`; an
  interrupted in-flight reply is marked `ambiguous` on restart, logged, and is
  never automatically resent.
- A send whose result is uncertain—for example a timeout after the request
  started but before its acknowledgement arrived—is **never** retried through
  the other channel. The `/chat/stream` protocol has no documented idempotency
  key, so blindly retrying could create two user messages. The existing
  ambiguous-delivery marking and notice apply instead. Inbound delivery is
  recorded persistently in `wechat/inbound_delivered.json` (latest 5000 IDs)
  after a Muse ack; `queue/pending` and `queue/ambiguous` are keyed by the same
  WeChat message ID, and startup reconciles a delivered ID if the process died
  between ack recording and queue cleanup. If a server message ID is missing,
  the bridge derives a deterministic `fallback-<sha256>` ID from sender,
  message content, and a 60-second time window; identical content from the same
  sender inside that window can collide (the documented trade-off for avoiding
  duplicate execution). Ambiguous queue records are capped at 2000 (oldest
  pruned at runtime and again at startup); replay of evicted very old records is the explicit
  retention trade-off.
- If the VM itself is unavailable to both identities, `connected` remains
  false and the durable inbox keeps one pending copy. When either channel
  recovers, the message is sent once. Switching gadget→web→gadget or repeated
  502 cycles does not create a second inbound item or a second reply send.
- Cookie expiry or rejection only disables the fallback channel and is shown
  in health/logs; it does not change the gadget primary connection. App-started
  replies remain available whenever either subscription is healthy, including
  while cookie fallback is active.
- Device tools exist only on the gadget connection. They are unavailable while
  chat is running through cookie fallback and return after gadget reconnects;
  the cookie client never registers a second gadget identity.

Presentation media follows the same two-channel rule. For a URL on the current
VM's `*.metaaivm.com` host, the bridge first requests the normalized
`/media/...` path through gadget, then retries the same path and VM through the
cookie Noise session. If both fail, the existing `/push` workaround remains
the final fallback.

Provide both credential sources:

```dotenv
MUSE_BACKEND=dual
DUAL_CHAT_FALLBACK=on
MUSE_CREDENTIALS_DIR=/data/muse
MUSE_WEB_COOKIE_FILE=/data/cookies-muse.txt
MUSE_WEB_KEEPALIVE_S=600
```

Health exposes `muse_chat_channel` (`gadget` or `web`),
`muse_chat_channel_reason`, `muse_chat_fallback_active`, and separate fallback
degradation/auth fields. Switch and send-fallback logs contain only channel,
reason, result, and exception type—never message text, cookies, or tokens.
Connection logs include `channel=gadget|web` and `purpose=chat|media`, so a
chat-fallback attempt is distinguishable from the media-only fallback session;
failures also include `phase`, fixed host/path, status or outcome, and elapsed
time.

### Mode comparison

| Item | `gadget` | `web` | `dual` |
|---|---|---|---|
| Prerequisites | BlueZ/Bluetooth and Muse app pairing | Browser sign-in and cookies file | Both |
| Messaging/subscriptions | Gadget | `hatch-web` | Gadget; immediate cookie takeover when gadget drops |
| Generated media | Gadget Noise tunnel | Cookie Noise tunnel | Gadget first, same-VM cookie fallback |
| Device tools | Opt-in (`DEVICE_TOOLS=on`) | Never | Opt-in through the gadget primary |
| Cookie rotation | Not used | Keepalive every 600 seconds; reconnect discovery may rotate `hatch_vml` | Same, in the fallback backend |
| Failure mode | Re-pair after device removal | Main backend degrades when cookies expire | Gadget drop selects cookie immediately; both down queues one copy; cookie failure only disables fallback |
| Credential risk | Device pairing state | Cookies grant full account access | Both secrets must be protected |

## Device tools (gadget and dual only)

`DEVICE_TOOLS` defaults to **off**. When it is enabled with `MUSE_BACKEND=gadget`
or `dual`, the bridge uses the existing paired Noise connection to open the
official `/api/gadget/control` stream and register:

- `system.run`: `/bin/bash -c`, stdout/stderr, exit code, timeout, and bounded
  output
- `file.read`: absolute-path reads in chunks of at most 64 KiB
- `file.write`: ordered chunks, atomic publication, optional SHA-256 check,
  parent creation, and overwrite control
- `device.health`: uptime/load, memory, disk, and software version where the
  host exposes them

No second Bluetooth pairing or extra connection is required. The web backend
never registers device tools, even if `DEVICE_TOOLS=on`.

| Variable | Default | Purpose |
|---|---|---|
| `DEVICE_TOOLS` | `off` | Enable the official gadget control stream and four tools |
| `DEVICE_TOOLS_WORKDIR` | `$BRIDGE_STATE_DIR/workspace` | Default `system.run` working directory; created when tools start |
| `DEVICE_TOOLS_TIMEOUT_MS` | `120000` | Default and maximum `system.run` timeout, capped at `600000` |
| `DEVICE_TOOLS_OUTPUT_BYTES` | `98304` | Per-stream output limit, capped at `98304` |

> **Security warning:** enabling device tools is equivalent to giving the
> paired Muse account shell and file access as the bridge process user. The
> image runs as UID/GID `10001`, so access is normally limited to the
> container filesystem and its mounted volumes. The setting is **not** a
> sandbox: `system.run` can use any network reachable by the container,
> including a host network, and `file.read`/`file.write` accept absolute paths
> allowed by that user's filesystem permissions. Do not mount credentials,
> host root filesystems, or a Docker socket unless you intend to grant them.
> Keep the default `off` when device control is not needed.

`DEVICE_TOOLS_WORKDIR` is only the default working directory; it is not a
chroot. Commands and absolute file paths can reach anything the bridge user can
access. Tool logs record only the tool name, result state, duration, exit code,
timeout flag, and truncation flag. They do not record command text, output,
file paths, or file contents. Tool results themselves are returned to the
authenticated Muse session.

The runtime image includes `bash` and the OpenSSH client (`ssh`). Commands
receive only a minimal environment with `HOME`, `PATH`, and locale settings;
other host environment variables and the host SSH agent are not inherited
automatically. To SSH to another machine, place the required key/config in the
mounted data volume and point `HOME` at it (for example `HOME=/data`, with keys
under `/data/.ssh/`, directory mode `0700`, and private-key file mode `0600`),
or pass a configuration file explicitly with `ssh -F /path/to/config`.

Only one process should register a given gadget identity. Enabling tools makes
this bridge claim `/api/gadget/control` for its paired identity, so stop any
separate `musegadget` process using that same identity first; otherwise the
two processes replace or kick each other's registration. With `DEVICE_TOOLS=off`
the bridge does not open the control stream and does not disturb a separate
official gadget service.

## Configuration

All runtime settings come from environment variables.

| Variable | Default | Purpose |
|---|---|---|
| `BRIDGE_STATE_DIR` | `./data`; `/data` in the image | State, queue, files, and logs; mode `0700` |
| `MUSE_CREDENTIALS_DIR` | `$BRIDGE_STATE_DIR/muse` | Gadget `identity.json`, `pairing.json`, `sdk_token` |
| `MUSE_BACKEND` | `gadget` | `gadget`, `web`, or `dual` |
| `DUAL_CHAT_FALLBACK` | `on` | Dual only: cookie fallback for chat/subscriptions; ignored by `gadget` and `web` |
| `DUAL_GADGET_FAILURE_GRACE_S` | `0` | Dual only: delay before switching away from an unavailable gadget; `0` keeps 502 failover immediate |
| `DUAL_GADGET_RECOVERY_STABLE_S` | `10` | Dual only: continuous gadget uptime required before switching back |
| `MUSE_SESSION_ID` | none | **Required** fixed Muse conversation ID |
| `MUSE_VM_ID` | empty | Optional VM ID filter; otherwise default/first VM |
| `MUSE_WEB_COOKIE_FILE` | `/data/cookies-muse.txt` | Netscape cookies for `web` or `dual` |
| `MUSE_WEB_KEEPALIVE_S` | `600` | Cookie refresh interval; `0` disables keepalive |
| `DEVICE_TOOLS` | `off` | Gadget/dual only: register official device tools; highly privileged |
| `DEVICE_TOOLS_WORKDIR` | `$BRIDGE_STATE_DIR/workspace` | Default command working directory; not a sandbox |
| `DEVICE_TOOLS_TIMEOUT_MS` | `120000` | Default and maximum command timeout, up to `600000` |
| `DEVICE_TOOLS_OUTPUT_BYTES` | `98304` | Per-stream output limit, up to `98304` |
| `WECHAT_OWNER_IDS` | empty | **Required** comma-separated sender IDs allowed to use the bridge |
| `WECHAT_API_BASE_URL` | `https://ilinkai.weixin.qq.com` | iLink API base URL |
| `WECHAT_CDN_BASE_URL` | `https://novac2c.cdn.weixin.qq.com/c2c` | iLink CDN base URL |
| `PUSH_HOST` | `127.0.0.1` | Loopback host for `/health` and `/push` only |
| `PUSH_PORT` | `8765` | Local HTTP port; `0` disables the server |
| `MCP_ENABLED` | `off` | Explicit MCP switch; only `on`/`true`/`1` enables it (case-insensitive) |
| `MCP_TOKEN` | empty | Bearer token for `/mcp`; required together with `MCP_ENABLED=on` |
| `MCP_HOST` | `127.0.0.1` | MCP bind host; change explicitly for LAN or container publishing |
| `MCP_PORT` | `8766` | Independent MCP HTTP port; `0` disables it and must differ from `PUSH_PORT` |
| `MCP_MAX_BODY_BYTES` | `65536` | Maximum MCP request body size |
| `MCP_MAX_TEXT_CHARS` | `8000` | Maximum Unicode characters in `send_message.text` |
| `MCP_MAX_CONCURRENCY` | `4` | Maximum simultaneous authenticated MCP requests |
| `MCP_RATE_LIMIT_PER_MINUTE` | `30` | Authenticated MCP request limit per minute |
| `MCP_REQUEST_TIMEOUT_S` | `15` | Maximum wait for a delivery acknowledgement before returning `queued` |
| `MCP_MAX_RECORDS` | `5000` | Hard bound for each persistent MCP delivery, batch, and batch-window store |
| `MCP_RECORD_TTL_S` | `604800` | Retention for completed MCP delivery/batch records before bounded cleanup |
| `MCP_MAX_DELIVERY_ATTEMPTS` | `100` | Retry limit for known-undelivered channel rejections |
| `MCP_BATCH_MAX_MESSAGES` | `50` | Maximum messages merged into one pending batch before immediate flush |
| `MCP_BATCH_MAX_CHARS` | `32000` | Maximum joined batch length before immediate flush; must be at least `MCP_MAX_TEXT_CHARS` |
| `LOG_LEVEL` | `INFO` | `DEBUG`, `INFO`, `WARNING`, `ERROR`, or `CRITICAL` |
| `BRIDGE_DEBUG` | `0` | Write full message debug data to the separate `0600` debug log |
| `TYPING_INTERVAL_S` | `10` | Typing renewal interval |
| `TYPING_IDLE_TIMEOUT_S` | `1800` | 30-minute fallback stop for typing without task activity |
| `STREAM_EARLY_SEND_ENABLED` | `0` | Off: send one reply after done. On: early sentence/segment bubbles |
| `STREAM_FLUSH_DELAY_S` | `0.5` | Early mode only: wait before a time-triggered segment |
| `STREAM_FIRST_FLUSH_CHARS` | `80` | Early mode only: first segment limit |
| `STREAM_FLUSH_CHARS` | `240` | Early mode only: later segment limit |
| `STREAM_MIN_FLUSH_CHARS` | `12` | Early mode only: minimum visible characters before time/volume flush |
| `MAX_INBOUND_FILE_BYTES` | `52428800` | Inbound file size limit |
| `MAX_DOWNLOAD_BYTES` | `104857600` | Image/voice/video download limit |
| `MAX_OUTBOUND_FILE_BYTES` | `104857600` | Outbound media size limit |
| `MAX_EXTRACTED_TEXT_CHARS` | `500` | Retained compatibility setting; inbound excerpts are not injected |
| `MAX_QUEUE_PENDING` | `2000` | Hard bound for durable pending messages; full queue pauses polling without discarding |
| `WECHAT_FILE_ALLOWED_DIRS` | empty | Extra outbound file roots, separated by `os.pathsep` |
| `STT_ENABLED` | `0` | Reserved local Whisper switch; inbound messages are not rewritten by it |
| `STT_MODEL_PATH` | empty | Local `faster-whisper` model directory |
| `STT_LANGUAGE` | empty | Optional language code |

Copy `.env.example` to a private `.env`. Never commit `.env`, `cookies-muse.txt`,
session files, gadget credentials, or the `data/` directory.

## Embedding, media, and conversation behavior

- **Fixed session:** every inbound message uses `MUSE_SESSION_ID`. The bridge
  does not create a new Muse conversation.
- **Owner allowlist:** only `WECHAT_OWNER_IDS` may interact. Unknown senders and
  group messages are dropped during polling; media is not downloaded for them.
- **Durable inbox:** accepted messages are written under `queue/pending` before
  forwarding. If Muse is disconnected, they remain on disk instead of being
  rejected by WeChat.
- **No automatic resend:** once a Muse send has started, a timeout/disconnect
  becomes `ambiguous` and is not retried blindly. Reply delivery uses persistent
  message-ID claims and `outbound_seen` so replayed events are not sent twice.
- **Shared reply forwarding:** after the first whitelisted WeChat message in a
  process, new final replies from that fixed Muse conversation—whether started
  in the app or from WeChat—are forwarded to WeChat. Historical replay is
  filtered by message ID.
- **Typing:** the iLink `sendtyping` endpoint controls the WeChat “typing”
  indicator, not a chat bubble. It starts immediately after a new inbound owner
  message and is renewed every 10 seconds while the task is active. App-started
  user messages and agent working/responding/compacting states can also trigger
  it. Terminal task/reply/error states stop it.

### Inbound media

- **Text and images:** text is forwarded as-is. Images are decrypted,
  compressed with Pillow when needed, and kept within the Muse 2 MiB image and
  4 MiB request limits.
- **Voice:** `voice_item.text` is preferred and shown as `[语音] <transcript>`.
  Without a WeChat transcript, the original SILK audio is stored under `files/`
  and the message only says `[语音]`. Local STT is not injected into the message.
- **Video:** the complete file is stored under `files/` with its real container
  extension, for example `video-20261218-213045.mp4`; duplicate names get `-2`,
  `-3`, and so on. The message is only `[视频]` or `[视频 m:ss]`. No keyframes,
  path, size, or marker are added.
- **Files:** filenames are sanitized and size-limited. The original is stored
  under `files/` with its original name; duplicates become `jph-2.js`,
  `jph-3.js`, and the displayed name matches the saved name. The message is
  `[文件] jph.js（40 KB）` with no path, raw byte count, excerpt, or marker.
- **Quotes:** inline `ref_msg` content is used first, followed by recent
  inbound/outbound cache lookup (500 items) and `partial_text`/`quotemd5`
  validation. If no content can be recovered, a short unavailable notice is
  used without exposing internal IDs.

### Outbound replies and media

- **One bubble by default:** `delta.text_append` is accumulated. The final text
  is sent after `delta.message_done` / `message.assistant`. Only replies over
  iLink's 2000-Unicode-grapheme hard limit are split, into the minimum number of
  parts. Set `STREAM_EARLY_SEND_ENABLED=1` if lower first-token latency matters
  more than keeping one bubble.
- **Options:** `[[hatch_widget:<id>]]` is rendered as ①–㊿ or ordinary numbered
  options. A numeric reply selects the matching original option text.
- **File markers:** `[[wechat-file:<path>]]` is removed from the reply and only
  ordinary files under `files/`, `WECHAT_FILE_ALLOWED_DIRS`, or an explicitly
  allowed absolute file are sent. Path traversal and symlink escapes are
  rejected.
- **WeChat emoji shortcodes:** common `[强]`, `[发呆]`, `[害羞]`, `[微笑]`, and
  other known codes are converted to Unicode emoji for normal text. Unknown
  codes, ordinary labels, Markdown inline code, and fenced code blocks are
  preserved.
- **Presentation media:** `image`, `video`, `audio`, and `file` payloads are
  searched recursively for HTTPS URLs, preferring original/large variants and
  ignoring low-priority preview/avatar/thumbnail keys. The current VM's
  `*.metaaivm.com/media/...` attachments are fetched through Noise and stored
  under `files/`; public URLs still pass SSRF/HTTPS validation. Audio is always
  sent as a file, never as a WeChat voice note. Media downloads run in background
  tasks so text replies are not blocked.
- **Media failures:** an inaccessible VM media attachment is retried through the
  cookie fallback only in `dual` mode. If both paths fail, WeChat stays quiet
  and a warning with `fallback=push` is logged. A public URL that passes
  validation but cannot be downloaded may fall back to a concise label/link.
  `/push` remains available for manual delivery.

## Local push API and health

`POST http://127.0.0.1:8765/push` accepts:

```json
{"file":"report.pdf","media_kind":"auto"}
```

It also accepts `text`, `owner_id` (must be in `WECHAT_OWNER_IDS`), and
`media_kind` (`auto`, `image`, `video`, or `file`). A relative `file` is resolved
under `$BRIDGE_STATE_DIR/files/`; absolute paths must be inside `files/` or a
configured `WECHAT_FILE_ALLOWED_DIRS` root. `auto` sends image/video extensions
as pictures/videos, and audio (`.wav`, `.mp3`, etc.) or other files as file
items. Text uses the same 2000-grapheme segment limit and obeys the same file
allowlist and size limits.

Responses:

- `200 {"ok":true,"parts":N}`: number of completed sends.
- `400`: invalid JSON, parameters, or path.
- `409 context_token_missing`: send a WeChat message first to cache a token.
- `409 context_token_expired_or_rejected`: iLink rejected the token; the bridge
  does not fall back to an unauthenticated send.
- `502 delivery_failed_or_unknown`: upload/send failed or its result is unknown;
  the API does not retry automatically.

`GET http://127.0.0.1:8765/health` reports queue, Muse, cookie-fallback, and typing
state. Its bounded-queue fields include `queue_pending`,
`queue_pending_limit`, `queue_pending_remaining`, `queue_backpressure`,
`queue_ambiguous`, `outbound_queue`, and their limits. Network diagnostics
include `last_safe_error`, per-channel `last_failure_stage`,
`last_failure_status`, and `next_retry_s`. MCP fields include
`mcp_enabled`, `mcp_server_enabled`, `mcp_server_status`, `mcp_delivery_queued`,
`mcp_delivery_sending`, `mcp_delivery_delivered`, `mcp_delivery_ambiguous`,
and their configured limit/remaining count. The process also writes
`/data/heartbeat.json` atomically every 15 seconds;
`wechat-muse-bridge healthcheck --max-age 90` is used by the image health
check.

## MCP server: direct Muse sends

The bridge can run a small MCP server so an external MCP client can send text
directly into a Muse conversation without going through WeChat. The listener is
off by default. It starts only when `MCP_ENABLED` is explicitly `on`, `true`, or
`1` (case-insensitive) **and** `MCP_TOKEN` is non-empty, with a non-zero
`MCP_PORT`. Setting only `MCP_TOKEN` never starts it. An invalid `MCP_ENABLED`
value is treated as off and logs a warning. If the switch is on but the token
is missing, the server stays stopped fail-closed and the rest of the bridge
continues normally. Disabling MCP does not affect WeChat, device tools,
`/health`, or `/push`.

The endpoint is stateless Streamable HTTP at `POST /mcp`. It returns ordinary
JSON responses (no server-initiated SSE stream) and supports the initialize
handshake plus `tools/list` and `tools/call` for protocol versions `2024-11-05`,
`2025-03-26`, `2025-06-18`, and `2025-11-25`. Resources, prompts, sampling,
subscriptions, and SSE streaming are intentionally not implemented.

### Tools and reply routing

- `send_message` requires `text` and accepts optional `session_id` (UUID),
  `idempotency_key`, `batch_quiet_seconds`, `batch_key`, and
  `batch_max_wait_seconds`. Omitting `session_id` targets `MUSE_SESSION_ID`, the
  same conversation used by WeChat. The tool sends only; it does not wait for
  the assistant's reply.
- `set_batch_window` changes the persistent quiet-period window for a
  `(session_id, batch_key)` group without sending a message. `quiet_seconds`
  is required; `session_id` and `batch_key` are optional.
- `flush_batch` immediately merges and sends the pending batch for the default
  or specified `session_id` and optional `batch_key`. It returns the delivery
  result; an empty batch returns a successful `status: "empty"` result.
- A message sent to the default WeChat session can have its subsequent assistant
  reply forwarded to WeChat through the existing subscription and active-owner
  rules. With multiple whitelisted owners and no active owner, the reply stays
  in Muse until a whitelisted owner sends a WeChat message.
- A different valid session UUID is sent through the same gadget/web channel
  selection, but that conversation is not subscribed or forwarded to WeChat,
  and its reply is not returned to the MCP caller.
- `health` returns a sanitized summary consistent with `/health`, including
  channel state, failure stages, queue counters, and MCP queue counts. VM IDs,
  credentials, message content, and full session identifiers are excluded.

Every accepted `send_message` call is first persisted under
`$BRIDGE_STATE_DIR/mcp/deliveries/` with mode `0600`. A single background worker
uses the existing gadget-primary/cookie-fallback send path. Results have
`status` set to `delivered`, `queued`, or `ambiguous` and include `session_id`,
`channel`, `message_id` when acknowledged, and `delivery_id`.

- `delivered`: Muse acknowledged the send, including the actual `gadget` or
  `web` channel used.
- `queued`: the message is durably accepted because both channels are
  unavailable or a known-undelivered rejection occurred. It is retried with
  capped exponential backoff (`2` through `60` seconds) until acknowledged or
  the retry limit is reached.
- `ambiguous`: the send outcome is unknown, for example an acknowledgement was
  lost, the process stopped in `sending`, or the state could not be persisted.
  It is never automatically retried.

Idempotency applies to `idempotency_key`: the same key with the same target and
text returns the stored result without sending again; the same key with
different content returns `idempotency_conflict`. Clients should always supply a
stable key. A call without a key creates a new delivery each time, so a client
must not blindly retry a timeout without one. Completed records discard the
message text and retain only a content hash; records are bounded by
`MCP_MAX_RECORDS` and expire after `MCP_RECORD_TTL_S`. A full record store
rejects new messages instead of evicting ambiguous or queued records.

### Quiet-period batching

Messages are sent immediately by default. Each `(session_id, batch_key)` group
has a persistent `quiet_seconds` setting whose initial value is `0`. The bridge
therefore adds no implicit delay and never merges messages until a caller sets a
positive window for that group:

- `batch_quiet_seconds` on `send_message` is optional. If omitted, this message
  uses the group's current setting. If supplied, the group setting is updated
  and persisted first, then this message is handled under the new setting.
  Passing `0` makes the group immediate. If a pending batch exists, the current
  message is appended to it and the accumulated messages plus the current
  message are sent as one combined message; they are not split into two sends.
- Setting `1` through `3600` stores messages in a pending batch. Each new
  message in the same batch resets the quiet deadline to its arrival time plus
  the current group window. When the deadline passes, accumulated text is
  merged in arrival order with exactly `\n\n` between message bodies; no
  timestamps, numbering, or rewriting are added. A one-message batch is sent
  unchanged.
- `set_batch_window` updates only the group setting and sends no message.
  Setting a smaller positive value recalculates the open batch deadline from
  its latest message arrival time plus the new value and flushes immediately if
  that deadline has already passed. Setting a larger value moves the quiet
  deadline later, but it remains capped by the batch's first-message
  `max_wait_deadline`. Setting `0` flushes only messages already accumulated;
  an empty group succeeds as a no-op. Setting a positive value on an empty
  group stores the setting for the next message.
- A group setting remains in effect after its batch is sent. Call
  `set_batch_window` with `0` (or pass `batch_quiet_seconds: 0` on a later
  `send_message`) to restore immediate sends for subsequent messages.
- Batches are isolated by `(session_id, batch_key)`. `batch_key` defaults to
  the empty string, and different sessions or keys never merge.
- `batch_max_wait_seconds` bounds a batch from its first message so continuous
  traffic cannot postpone it forever. It accepts `1`–`86400`; when omitted the
  default is three times `batch_quiet_seconds`, capped at `3600`. The value
  from the first message remains the batch's maximum wait.
- `MCP_BATCH_MAX_MESSAGES` (default `50`) and `MCP_BATCH_MAX_CHARS` (default
  `32000`) flush a batch early when reached. If an incoming message would push
  an existing batch over a limit, the existing batch is flushed first and the
  new message starts a new batch.
- For a group, immediate sends first hand pending batches to the ordered
  delivery worker, oldest first. With an open batch, an explicit `0` on
  `send_message` includes the current message in that single combined flush;
  otherwise a message after a batch has already been closed is sent separately.
  Different batch keys are unaffected.

A batched call returns `status: "batched"` with `batch_id`, `message_count`,
`total_chars`, `batch_state`, and Unix timestamps `expected_flush_at`,
`quiet_deadline`, and `max_wait_deadline`. `expected_flush_at` is the earlier of
the quiet deadline and maximum-wait deadline. Pending batches and each
message's idempotency metadata are stored under
`$BRIDGE_STATE_DIR/mcp/batches/`; persistent group window settings are stored
under `$BRIDGE_STATE_DIR/mcp/batch_groups/`. After restart, both settings and
deadlines are restored, expired deadlines are flushed promptly, and unexpired
batches continue their remaining wait.

Flushing uses the stable `batch_id` as the delivery idempotency key through the
same gadget-primary/cookie-fallback queue. A crash before or after the delivery
record is created cannot resend the batch: retry finds the same delivery by
`batch_id`. An uncertain acknowledgement marks the whole batch `ambiguous` and
never retries it. Each input message's `idempotency_key` remains idempotent:
the same key, text, session, and batch key returns the original batch
information without adding another message or resetting its quiet timer;
different content or a different batch key returns `idempotency_conflict`.
Closed batch files discard message text and retain only hashes/counts. Health
summaries include `mcp_batches_pending`, open/flushing counts,
`mcp_batches_next_flush_at`, and bounded-store counters.

Example batched arguments for `send_message`:

```json
{
  "text": "First part of a longer note",
  "session_id": "00000000-0000-4000-8000-000000000000",
  "idempotency_key": "note-2026-12-20-part-1",
  "batch_quiet_seconds": 180,
  "batch_key": "research-notes",
  "batch_max_wait_seconds": 540
}
```

To send that pending group immediately, call `tools/call` with:

```json
{
  "name": "flush_batch",
  "arguments": {
    "session_id": "00000000-0000-4000-8000-000000000000",
    "batch_key": "research-notes"
  }
}
```

To change only the persistent window for a group, use `set_batch_window`:

```json
{
  "name": "set_batch_window",
  "arguments": {
    "session_id": "00000000-0000-4000-8000-000000000000",
    "batch_key": "research-notes",
    "quiet_seconds": 0
  }
}
```

This flushes the pending `research-notes` batch, sets its window to immediate,
and leaves other groups unchanged. Passing `"batch_quiet_seconds": 0` in a later
`send_message` performs the same window change and also combines that message
with any pending batch in one send.

### Enable and configure

Use a long random token and keep the environment file private (`0600`):

```dotenv
MCP_ENABLED=on
MCP_TOKEN=replace-with-long-random-token
MCP_HOST=127.0.0.1
MCP_PORT=8766
```

`MCP_HOST=127.0.0.1` is the safe default for a client running on the same host
or sharing the container network namespace. To serve a client outside a
container, set `MCP_HOST=0.0.0.0` inside that container and publish only the
needed interface, for example `-p 127.0.0.1:8766:8766`. For LAN access, bind
explicitly to the intended LAN address and add network/firewall restrictions.
Each bridge container should use its own token and a different host port when
multiple bridges share one Docker host.

Example MCP client configuration (field names vary slightly by client):

```json
{
  "mcpServers": {
    "wechat-muse-bridge": {
      "type": "http",
      "url": "http://127.0.0.1:8766/mcp",
      "headers": {
        "Authorization": "Bearer replace-with-long-random-token"
      }
    }
  }
}
```

Example direct tool call with curl:

```sh
curl -sS http://127.0.0.1:8766/mcp \
  -H 'Authorization: Bearer replace-with-long-random-token' \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json, text/event-stream' \
  -H 'MCP-Protocol-Version: 2025-11-25' \
  -d '{
    "jsonrpc": "2.0",
    "id": 1,
    "method": "tools/call",
    "params": {
      "name": "send_message",
      "arguments": {
        "text": "Message for Muse",
        "idempotency_key": "caller-generated-stable-key"
      }
    }
  }'
```

### MCP security

`MCP_TOKEN` is a bearer credential: it grants permission to send messages to
Muse sessions reachable by this bridge, not just to the default conversation.
Never commit it, log it, reuse it across public services, or expose the plain
HTTP listener to the public internet. There is no built-in TLS or user panel;
if remote access is unavoidable, place the endpoint behind an authenticated TLS
reverse proxy and restrict source networks. Missing or incorrect credentials
return `401` without details. Requests are bounded by body/text size, a
concurrency gate, and a per-minute rate limit. Audit logs contain only the tool
name, target session suffix, result, and elapsed milliseconds—never the token,
message text, or full session ID. Batch flush audit records contain only
`batch_id`, message count, total character count, result, and elapsed time.

## Docker and ARM64 builds

The image is based on `python:3.11-slim-bookworm`. Runtime system packages are
`ffmpeg`, `ca-certificates`, and `libgomp1`; `git` is installed only in the wheel
build stage. Pillow, cryptography, and graiax-silkcoder use available aarch64
manylinux wheels. The build stage creates wheels, and the runtime stage installs
them offline. No compilation runs inside the runtime container.

Cross-building `linux/arm64` from an x86_64 host needs Docker Buildx with QEMU
build support:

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

Transfer the image archive and private state directory to the target ARM64 host,
then load and run the image there. Do not rebuild inside a small router or
production target.

Local run with host networking:

```sh
docker run -d \
  --name wechat-muse-bridge \
  --restart unless-stopped \
  --network host \
  --env-file /secure/path/bridge.env \
  -v /secure/path/state:/data \
  wechat-muse-bridge:local
```

The state volume needs `wechat/session.json`; `gadget`/`dual` also need `muse/`
pairing credentials; `web`/`dual` also need a writable `0600`
`cookies-muse.txt`. If `/push` is not needed, set `PUSH_PORT=0` and bridge
networking is sufficient. Health checks read `/data/heartbeat.json` and do not
require publishing a port.

The default image does not install `faster-whisper`. `INSTALL_STT=1` and the
`STT_*` settings remain available for future/optional local transcription, but
current inbound messages follow the “show what WeChat shows” rule and do not
inject local transcripts.

## Development and tests

Python 3.9 or newer is supported; the container uses Python 3.11.

```sh
python -m venv .venv
. .venv/bin/activate
python -m pip install -e ".[dev]"
python -m pytest -q
ruff check .
```

Tests do not contact real WeChat or Muse services. HTTP/CDN behavior uses
`httpx.MockTransport`, Muse sessions use fakes, and the pinned official
`musegadget` Noise initiator/responder fixtures cover handshake behavior.

## Security and privacy

- Cookies are full-account Muse credentials. Treat `cookies-muse.txt`,
  `wechat/session.json`, gadget files, `.env`, and `data/` as secrets.
- The bridge never logs cookie or token values. Default logs omit message
  bodies; `BRIDGE_DEBUG=1` writes full message debug data only to a separate
  `0600` log. Treat debug logs as sensitive too.
- `/health` and `/push` bind to a loopback host only. Do not expose them through
  a reverse proxy or publish port 8765.
- Outbound file paths are restricted to `files/` and configured allowlisted
  roots; traversal and symlink escapes are rejected.
- `DEVICE_TOOLS=on` grants shell and absolute-path file access as the bridge
  process user through the paired gadget connection. Keep it off unless
  required, use a minimally mounted unprivileged container, and never run a
  second `musegadget` with the same identity at the same time.
- The repository never ships real cookies, tokens, WeChat login state, pairing
  state, or personal conversation IDs.

## Known limitations

- The web backend uses Muse's internal web APIs. Changes to `/api/session`,
  `/api/hatch/token`, cookie names, or the `hatch-web` Noise endpoint can break
  it. Re-exporting cookies does not fix a protocol change.
- Cookie sessions can expire or be revoked. Re-export from a logged-in browser;
  the bridge cannot recover a revoked session locally.
- With `dual` chat fallback enabled, the cookie identity keeps a standby
  subscription so failover is immediate. This is a second read-only Noise
  session; it does not forward duplicate replies or register device tools.
- When gadget and cookie transports are both unavailable (for example when the
  VM itself is down), inbound WeChat messages remain in the durable queue. A
  request already sent whose acknowledgement is lost is marked ambiguous and
  is not retried across channels, because no idempotency key is documented.
- The same `cookies-muse.txt` should be written by one bridge process. The
  atomic rotation is not a multi-instance distributed lock.
- Real WeChat QR login, BLE pairing, Muse subscription event shapes, generated
  media fields, and upstream permissions vary by account and deployment. Validate
  them with your own account.
- Replies that Muse never replays while the subscription is disconnected cannot
  be recovered. Replayed events are deduplicated by message ID.
- Inbound/outbound idempotency records are intentionally bounded:
  `inbound_delivered.json` and the poller `seen_ids.json` keep 5000 IDs each,
  `outbound_seen.json` keeps 2000 reply/presentation records, and the ambiguous
  queue keeps 2000 oldest-cleaned records. A replay evicted beyond those caps
  can no longer be recognized. When WeChat omits a stable message ID, the
  60-second fallback hash treats identical content from the same sender in the
  same window as the same message.
- The durable pending inbox also has a hard `MAX_QUEUE_PENDING` cap (default
  2000). At capacity, polling pauses and its uncommitted cursor is retried;
  new messages are not dropped, but delivery waits until pending work drains.
- Generated media and `media/outbound/` are not deleted automatically. Monitor
  the state volume and clean old files according to your retention policy.
- Images over 2 MiB are converted with Pillow; animated GIFs keep only the first
  frame on that path. HEIC/AVIF support depends on the installed Pillow
  decoders.
- Inbound files are stored with their original names and are not pasted into
  messages. A configured Muse file-reading tool must use the filename shown in
  the message; duplicate names are `-2`, `-3`, and so on.
- Device tools execute with the bridge user's permissions rather than a
  separate sandbox account. `DEVICE_TOOLS_WORKDIR` does not restrict `cwd` or
  absolute file paths, and a host-network container can reach host-reachable
  networks. Verify the deployed container mounts and user before enabling it.
- File excerpts are not added to inbound messages, and inbound video is not
  converted to keyframes. The Muse agent must inspect the stored original when
  it needs the contents.
- Muse's published `*.metaaivm.com` media addresses are normally reachable only
  inside the Noise tunnel. A gadget identity may receive 403; `dual` mode can
  retry with the same VM's cookie identity, while the final fallback is
  `/push`.
- `context_token` lifetime is controlled by iLink and is not exposed here. The
  bridge requires a cached token and maps explicit rejection to `409`.
- The bridge supports one iLink bot login at a time. Multiple owner IDs only
  control access to the same fixed Muse session.

## License and notices

This project is released under the MIT License. See [`LICENSE`](LICENSE) for the
full text and [`THIRD_PARTY_NOTICES.md`](THIRD_PARTY_NOTICES.md) for third-party
components, reference projects, pinned revisions, and licenses.
