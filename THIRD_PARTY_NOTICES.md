# Third-party notices

This project is released under the **MIT License** (see [`LICENSE`](LICENSE)).
All direct dependencies use permissive licenses compatible with MIT
redistribution. No code was copied from `wong2/muse-in-wechat`, which has no
LICENSE; it was used only as behavioral reference.

## Runtime protocol dependencies

- **musegadget** (`linux/` subdirectory of
  `facebookincubator/muse-gadget-sdk`), pinned to commit
  `1ac9c405169f719d8cea52755c2105275df2a38e`, **Apache-2.0**.
  Source: <https://github.com/facebookincubator/muse-gadget-sdk>.
  Used for pairing, Noise XX, Noise framing, Noise HTTP multiplexing,
  WebSocket support, the BlueZ pairing entry point, and the authenticated
  gadget control stream. The `system.run`, `file.read`, `file.write`, and
  `device.health` command schemas and behavior were implemented with reference
  to the same Apache-2.0 SDK's `executor.py`, `fileops.py`, and
  `link_client.py`; the bridge executor is a separate bounded implementation.
- **muse-client@0.4.0** (`wong2/muse-client`), **Apache-2.0**.
  Source: <https://github.com/wong2/muse-client>.
  Used only to verify account, conversation, and event protocol behavior.

## Protocol and boundary references

- **@tencent-weixin/openclaw-weixin 2.4.10** (Tencent), **MIT**.
  Source: <https://www.npmjs.com/package/@tencent-weixin/openclaw-weixin>.
- **nightsailer/wechat-clawbot**, commit
  `80e2e11418d2e745bfa9b1d215c9a791bec8d4f7`, **MIT**.
  Source: <https://github.com/nightsailer/wechat-clawbot>.
  Primary iLink protocol reference.
- **Oaklight/weilink**, commit
  `e04f283b1293fa43a9ef8e1f92d5c8f7029a4a60`, **MIT**.
  Source: <https://github.com/Oaklight/weilink>. Cross-check reference.
- **gfydfhcf/wechat-ilink-muse-bridge**, commit
  `27f2d02315b026b1a80db56f661b2f55b1762e6e`, **MIT**.
  Source: <https://github.com/gfydfhcf/wechat-ilink-muse-bridge>.
  Reference for media, quoted-message, deduplication, and safety behavior.
- **Echiiiro453/muse-gateway**, reviewed at commit
  `9b98911b160520cf05af7d39e3769ecd0a8cc71e` (previously reviewed at
  `e4317c61deb98d1d29ef6d2dc33d363a6363ecdf` and `0a7d7a8cddcaa8e567b90c653240c2bc7ba035b0`), **MIT**.
  Source: <https://github.com/Echiiiro453/muse-gateway>.
  Reference for browser cookies, `/api/session` refresh, `/api/hatch/token`
  and notary order, `hatch-web` Noise, cookie rotation, and fetching VM media
  through Noise at the normalized `/media/...` path, plus `vm_state` handling
  and best-effort `/api/hatch/vm/wake` after tunnel failures. This project
  reimplements the behavior and does not copy source code.
- **react-wechat-emoji@1.0.8**
  (`hexh250786313/react-wechat-emoji`, npm `gitHead`
  `6a0455448f51185d9c3b463c452bdaec10bea3b4`), **MIT**.
  Source: <https://github.com/hexh250786313/react-wechat-emoji>.
  Used only to review the WeChat shortcode name list; Copyright (c) 2021
  k1ryu1ma. Unicode mappings were compiled separately. No images, UI
  components, or parser code were used.

## Python runtime dependencies

License identifiers below follow installed package metadata:

- cryptography (Apache-2.0 OR BSD-3-Clause)
- httpx (BSD-3-Clause)
- websockets (BSD-3-Clause; used directly and by `musegadget`)
- Pillow (MIT-CMU)
- qrcode (BSD-3-Clause)
- uniseg (MIT)
- pypdf (BSD-3-Clause)
- python-docx (MIT)
- openpyxl (MIT)
- python-pptx (MIT)
- graiax-silkcoder (BSD-3-Clause)
- faster-whisper (optional, MIT)

## Binary and system components

- FFmpeg, installed from Debian packages in the container image and distributed
  under its own license terms
- Debian base image, `ca-certificates`, and `libgomp1`
