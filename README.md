<div align="center">

# 🦀 rust2rtc

**A pure-Rust [go2rtc](https://github.com/AlexxIT/go2rtc) replacement with a built-in SIP intercom bridge.**

Drop-in for [Frigate](https://frigate.video/) &nbsp;·&nbsp; Built for [ESPHome Intercom](https://github.com/n-IA-hane/esphome-intercom) &nbsp;·&nbsp; In-process media pipeline

[![License: GPL v3](https://img.shields.io/badge/License-GPLv3-blue.svg)](LICENSE)
![Rust](https://img.shields.io/badge/Rust-1.85%2B-orange?logo=rust&logoColor=white)
[![Latest release](https://img.shields.io/github/v/release/kiddyfurby/rust2rtc?color=brightgreen)](https://github.com/kiddyfurby/rust2rtc/releases/latest)
[![Downloads](https://img.shields.io/github/downloads/kiddyfurby/rust2rtc/total?color=blue)](https://github.com/kiddyfurby/rust2rtc/releases)
![Platforms](https://img.shields.io/badge/platforms-linux%20%7C%20macos-lightgrey)

</div>

---

`rust2rtc` is a high-performance media gateway that speaks the **go2rtc** protocol and adds a **full-duplex SIP intercom bridge**. Point it at your RTSP or Reolink Baichuan (`baichuan://`) cameras and you get WebRTC, MSE, RTSP, snapshots, in-process MP4 recording, and dialable/conference SIP intercom extensions — all from a single, statically linked binary.

Already running **Frigate**? Drop `rust2rtc` in as its `go2rtc` binary and keep the rest of your setup unchanged.

## Why rust2rtc?

| Capability | What you get |
| :--- | :--- |
| **Drop-in `go2rtc`** | Same REST, WebSocket, and RTSP APIs. Works with Frigate, Advanced Camera Card, Home Assistant, and `video-rtc.js`. |
| **SIP intercom bridge** | Turn ordinary RTSP cameras into SIP extensions with live video fan-out, two-way audio takeover, and doorbell conference calling — including [ESPHome Intercom](https://github.com/n-IA-hane/esphome-intercom) panels and VoIP phones. |
| **Performance-optimized** | Pure Rust, zero GC, zero-FFmpeg ingestion/transcoding/recording. Single-digit MB RSS and near-zero idle CPU. |

## How it fits together

```text
                       ┌─► WebRTC (WHEP + WS) ─► browsers / Frigate / Home Assistant
                       ├─► MSE / fMP4 (video + audio)
RTSP / Baichuan ─────► rust2rtc ─► RTSP relay (:8554)
 (H.264/H.265 +        ├─► SIP intercom & doorbell conference (H.264 / RFC 2435 JPEG, G.711 / L16) ─► ESPHome Intercom / VoIP phones
  AAC/G.711)           └─► In-process MP4 recording (video + audio) ─► Frigate cache
```

## Feature highlights

- **In-process RTSP & Reolink Baichuan clients** — no `ffmpeg -c copy` ingestion; native RTSP Digest/Basic auth & TCP interleaved transport alongside native `baichuan://` TCP 9000 H.264/H.265 video + AAC audio ingest.
- **WebRTC & MSE with audio** — WHEP (`/api/webrtc`), go2rtc WebSocket signaling (`/api/ws?src=`), MSE/fMP4 live streams with AAC audio (native remux or tuned G.711 → AAC-LC for Safari/iOS), and WebRTC with universally-supported Opus.
- **Two-way audio** — pure-Rust AAC/G.711 → Opus and AAC/G.711 → `L16/16000/1` transcoding with camera-clock lip-sync and shared broadcast tracks.
- **SIP intercom & multi-panel conference** — auto-registration, multi-panel video fan-out with exclusive talk takeover (re-INVITE or active-audio mic arbitration), outbound doorbell conference calling with muted auto-answer preview (`Call-Info: answer-after=0`) and configurable timeout, per-target routed local IP, H.264 and RFC 2435 JPEG video, and PCMA/PCMU/L16 audio.
- **Doorbell button triggers & benchmarking** — native Reolink Baichuan TCP 9000 push events alongside Home Assistant `binary_sensor.*_visitor` WebSocket triggers, with cooldown deduplication and trigger-latency benchmarking (`/api/doorbell/benchmark`, `/api/doorbell/ring`).
- **Zero-FFmpeg recording** — in-process MP4 video + AAC audio segments (native remux or G.711 → AAC-LC, nginx-vod HLS compatible) for Frigate's cache via a tiny `ffmpeg` shim.
- **Snapshots & MJPEG** — `/api/frame.jpeg` and `/api/stream.mjpeg` with shared transcoder deduplication.
- **REST API** — `/api/streams`, SIP controls (`/api/sip/accounts`, `/api/sip/call`, `/api/sip/takeover`, `/api/sip/hangup`), doorbell controls (`/api/doorbell/ring`, `/api/doorbell/benchmark`), and a built-in dashboard on `:1984`.

## Performance

**Headline savings on a 10-camera box:** idle RAM 3.6× smaller, recording RAM cut 91% (39 MB vs ~420 MB for 14 streams), gateway RSS 83% smaller with GOP cache off (40 MB vs 243 MB), and zero GC pauses — while keeping the original RTSP keyframes intact for exact segment stitching.

Measured on an **Orange Pi 5 Plus** (Rockchip RK3588: 4× Cortex-A76 + 4× Cortex-A55, 8 GB RAM), Debian GNU/Linux 13 (trixie), aarch64, Linux 6.x, static musl build. Idle figures are a clean config (no streams, no SIP) sampled over 5 s from `/proc/<pid>/statm` and `/proc/<pid>/stat`; production figures are the live deployment (10 cameras, 21 sources, SIP intercom, in-process recording).

| Metric | go2rtc 1.9.4 | rust2rtc 0.10.8 |
| :--- | :---: | :---: |
| Idle memory (RSS), no streams | **15.0 MB** (7 threads) | **4.2 MB** (9 threads) — **3.6× smaller** |
| Idle memory with SIP intercom enabled | n/a (not supported) | **5.1 MB** (4 threads) |
| Recording, 14 streams | **~420 MB** (14 external FFmpeg procs) | **35 MB** (14 in-process shims) — **92% cut** |
| Gateway memory, all streams (GOP cache off) | ~15 MB | **40 MB** (audio transcode, MSE/WebRTC fan-out) |
| Total pipeline, 10 cams (GOP cache off) | **~564 MB** | **222 MB** — saves **342 MB (61%)** |

*go2rtc 1.9.4 is the upstream binary (linux/arm64); rust2rtc is the static musl aarch64 build deployed as Frigate's `go2rtc`/`ffmpeg` shim. The shared FFmpeg detect pool uses the RK3588 VPU (rkmpp) + RGA and is identical for both since Frigate spawns it in both cases. The production rust2rtc figure includes SIP intercom registration, in-process MP4 recording, and WebRTC/MSE audio transcoding for all cameras.*

**Why in-process recording is better:** rust2rtc is the RTSP client, so it sees the camera's original stream once — the exact keyframe boundaries, timestamps, and SPS/PPS the camera sent. Its recorder writes MP4 segments directly from those RTP frames with no re-encode and no re-demux round-trip through `ffmpeg`. An external-FFmpeg recorder has to receive the same stream over a second RTSP pull, re-demux it, and re-cut on segment boundaries, which can shift keyframe alignment, drop parameter sets across segment seams, and inflate RSS (~25–38 MB per camera). Because rust2rtc keeps the original RTSP keyframe data end-to-end, every recording segment starts on a true camera keyframe with intact SPS/PPS, so playback and Frigate's segment stitching are exact.

*Measured on macOS (arm64) and Linux (aarch64) with a multi-camera configuration.*

## Quick start

- **Dashboard**: <http://localhost:1984>
- **RTSP relay**: `rtsp://localhost:8554/<stream>`
- **WebRTC WHEP**: `POST /api/webrtc?src=<stream>`
- **Snapshot**: `GET /api/frame.jpeg?src=<stream>`

Run it:

```bash
./rust2rtc
```

## Build

Requires Rust 1.85+ (edition 2024). FFmpeg on `PATH` is optional and only needed for on-demand transcoding.

```bash
git clone https://github.com/kiddyfurby/rust2rtc.git
cd rust2rtc

just mac          # macOS arm64
just linux-amd64  # static Linux x86_64
just linux-arm64  # static Linux ARM64
```

Run the freshly built binary:

```bash
./target/release/rust2rtc
```

## Install

### Download a prebuilt binary

Linux binaries are fully static (musl) — no runtime dependencies.

```bash
# Linux ARM64 (RK3588, Orange Pi, Raspberry Pi, Home Assistant OS)
curl -L -o rust2rtc https://github.com/kiddyfurby/rust2rtc/releases/latest/download/rust2rtc_linux_arm64
chmod +x rust2rtc && ./rust2rtc

# Linux x86_64 (servers, mini PCs, Docker)
curl -L -o rust2rtc https://github.com/kiddyfurby/rust2rtc/releases/latest/download/rust2rtc_linux_amd64
chmod +x rust2rtc && ./rust2rtc
```

macOS builds are on the [Releases](https://github.com/kiddyfurby/rust2rtc/releases/latest) page.

### Drop-in for Frigate

Already using Frigate? Swap in `rust2rtc` and keep your existing setup.

1. Copy the binary into Frigate's config directory as `go2rtc`:

   ```bash
   cp dist/rust2rtc_linux_arm64 /path/to/frigate/config/go2rtc
   chmod +x /path/to/frigate/config/go2rtc
   ```

2. Restart Frigate. Its s6 runner launches `rust2rtc` exactly like `go2rtc`.

### Zero-FFmpeg recording (optional)

Symlink the binary as Frigate's `ffmpeg` to record in-process and cut per-camera recording RAM by ~93%:

```bash
mkdir -p /path/to/frigate/config/ffmpeg/bin
ln -sf ../../go2rtc /path/to/frigate/config/ffmpeg/bin/ffmpeg
ln -sf /usr/lib/ffmpeg/6.0/bin/ffprobe /path/to/frigate/config/ffmpeg/bin/ffprobe
```

Then set `ffmpeg.path: /config/ffmpeg` in `config.yml`. Non-recording calls fall through to real FFmpeg.

## SIP intercom bridge

`rust2rtc` registers your camera streams as SIP extensions and bridges two-way audio and video to any SIP endpoint — including [ESPHome Intercom](https://github.com/n-IA-hane/esphome-intercom) wall panels.

```yaml
sip:
  server: "198.51.100.5:5060"        # your SIP PBX or Home Assistant VoIP
  auto_register_streams: true
  base_extension: 101
  auto_password: "YourSecurePasswordHere"
```

Dial extension `101` from a phone or intercom panel to see and talk to that camera. Multiple panels can watch live video simultaneously via fan-out; whichever panel unmutes claims exclusive ownership of the camera's two-way talk backchannel.

### Doorbell conference calling

Pressing a wired/Reolink doorbell can automatically ring multiple SIP panels into a muted auto-answer video preview conference using native Baichuan TCP 9000 push events and/or a Home Assistant `binary_sensor.*_visitor` entity:

```yaml
doorbells:
  doorbell:
    entity: "binary_sensor.doorbell_visitor"
    baichuan: "baichuan://admin:YourPasswordHere@198.51.100.50:9000"
    sip_targets:
      - "sip:living-room-display@198.51.100.42:5060"
      - "sip:dining-room-panel@198.51.100.36:5060"
    conference: true
    preview_timeout_secs: 30
    cooldown_seconds: 15
```

Answering panels start muted in live video preview (`Call-Info: answer-after=0`) and hang up automatically after `preview_timeout_secs` if nobody unmutes; unmuting claims exclusive two-way talk while leaving the call active. When both `baichuan` and `entity` are configured, `rust2rtc` deduplicates triggers across `cooldown_seconds` and records which source arrived first (`GET /api/doorbell/benchmark`, `POST /api/doorbell/ring`).

## Configuration

Copy the fully documented reference and edit it:

```bash
cp rust2rtc.sample.yaml rust2rtc.yaml
```

See [`rust2rtc.sample.yaml`](rust2rtc.sample.yaml) for every option — streams, WebRTC ICE, Frigate warm-up, SIP accounts, and doorbell automation.

## Compatibility

| Interface | Status |
| :--- | :--- |
| go2rtc REST streams API | ✅ GET / PUT / POST / DELETE |
| go2rtc WebSocket signaling (`/api/ws`) | ✅ |
| WebRTC WHEP (`/api/webrtc`) | ✅ H.264 & H.265 |
| MSE / fMP4 | ✅ video + audio (AAC) |
| RTSP server & client (TCP) | ✅ |
| Reolink Baichuan (`baichuan://`, TCP 9000) | ✅ H.264, H.265, AAC & doorbell push |
| SIP intercom & multi-panel conference (G.711, L16, H.264, RFC 2435 JPEG) | ✅ |
| Doorbell triggers (Baichuan push & HA WebSocket) | ✅ conference auto-answer & latency benchmark |
| JPEG snapshots & MJPEG | ✅ |
| Frigate in-process recording | ✅ via ffmpeg shim (video + audio) |
| RTSP UDP / multicast | 🚧 planned |
| HomeKit | 🚧 planned |

## Contributing

Issues and PRs are welcome — new protocols, codecs, SIP features, tests, and performance work all help. Open an issue or send a pull request.

## 🙏 Acknowledgements

`rust2rtc` would not exist without [go2rtc](https://github.com/AlexxIT/go2rtc).

go2rtc is a remarkable piece of software: a tiny, fast, multi-protocol streaming gateway that quietly became the backbone of the self-hosted camera world. Its clean streams model, its REST/WebSocket API, and the `ffmpeg:` source syntax are so well designed that an entire ecosystem — Frigate, Home Assistant, Advanced Camera Card — builds on top of them. It is portable, dependable, and astonishingly capable for its size.

Massive thanks to [AlexxIT](https://github.com/AlexxIT) for building and sharing it. `rust2rtc` is an attempt to carry that same spirit forward in Rust: keep the API and the go2rtc way of doing things intact, while pushing performance and adding a SIP intercom bridge. If this project is useful to you, go star [go2rtc](https://github.com/AlexxIT/go2rtc) — it deserves it.

## License

Released under the [GNU General Public License v3.0](LICENSE). Copyright © 2026 Garfield Ip. Made possible by [AlexxIT](https://github.com/AlexxIT)'s [go2rtc](https://github.com/AlexxIT/go2rtc).