# Relaybit

<p align="center">
  <strong>Multi-stream to Kick & YouTube from one OBS stream — zero transcoding, zero copies.</strong>
</p>

[![CI](https://github.com/ith3scp/relaybit/actions/workflows/ci.yml/badge.svg)](https://github.com/ith3scp/relaybit/actions/workflows/ci.yml)
[![Release](https://github.com/ith3scp/relaybit/actions/workflows/release.yml/badge.svg)](https://github.com/ith3scp/relaybit/releases)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

<p align="center">
  <img src="docs/dashboard.png" alt="Relaybit dashboard — live stream relayed to Kick and YouTube" width="360">
</p>

Relaybit is a high-performance local RTMP ingest server and multi-destination RTMP/RTMPS relay for **Kick** and **YouTube**, built in pure Rust with a native GPU-rendered UI ([`anomalyco/rune`](https://github.com/anomalyco/rune)). Stream once in OBS; Relaybit fans the raw stream out to every destination at once.

## Download

Grab the latest `Relaybit-windows-x86_64.zip` from the [Releases page](../../releases), unzip it anywhere, and run `relaybit.exe`. No installer, no runtime dependencies.

> Building from source? See [Building](#building--running).

## What It Does

1. Runs a local RTMP ingest server (default `rtmp://127.0.0.1:1935/live`) with an auto-generated private stream key.
2. You paste that **Local Server URL** and **Local Stream Key** into **OBS Studio** (`Settings → Stream → Service: Custom…`) and click **Start Streaming**.
3. On the **Setup** tab, you enter your **Kick** (`rtmps://…`) and **YouTube** (`rtmp://…` or `rtmps://…`) server URLs and stream keys, then **Save & Apply**.
4. The engine relays your OBS stream simultaneously to Kick and YouTube with **zero transcoding** and **zero-copy packet fan-out**. Kick and YouTube toggles live right on the Dashboard — flip one mid-stream and it joins on the next keyframe.

## Quick OBS Setup

1. Launch Relaybit (the local RTMP server auto-starts on `rtmp://127.0.0.1:1935/live`).
2. Open the **Setup** tab:
   - Paste your **Kick Server URL** (e.g. `rtmps://fa723fc1b171.global-contribute.live-video.net:443/app`) and **Kick Stream Key**.
   - Paste your **YouTube Server URL** (`rtmp://a.rtmp.youtube.com/live2` or `rtmps://a.rtmps.youtube.com/live2`) and **YouTube Stream Key**. The **RTMP / RTMPS** switch fills in YouTube's standard URL for you.
   - Click **Save & Apply**.
3. Back on **Dashboard**, copy **Server URL** and **Stream Key**.
4. In **OBS Studio**:
   - `Settings → Stream → Service: Custom…`
   - Paste **Server** and **Stream Key**
   - Click **Start Streaming** — Relaybit flips to **LIVE** and both destinations come up.

> **Live Dashboard at a glance:** the header pill shows READY / LIVE / STOPPED / ERROR, each destination card shows its state (LIVE, CONNECTING, RETRY #n, KEY NEEDED, DISABLED) plus a live stats line (bitrate, sent, dropped, reconnects), and the **Logs** tab carries the full engine log with error counts on the tab badge.

## Configuration

Everything is stored in one JSON file and written on **Save & Apply**:

| Platform | Path |
|---|---|
| Windows | `%APPDATA%\relaybit\Relaybit\config\config.json` |
| Linux | `~/.config/relaybit/config.json` |
| macOS | `~/Library/Application Support/dev.relaybit.Relaybit/config/config.json` |

Fields (editable in the app under **Advanced**):

| Field | Default | Meaning |
|---|---|---|
| `bind_addr` | `127.0.0.1` | Ingest bind address. Set `0.0.0.0` only if OBS runs on another machine — the stream key is the only auth. |
| `port` | `1935` | Ingest TCP port (standard RTMP). |
| `app_name` | `live` | RTMP app path (`rtmp://host:port/<app>/<key>`). |
| `stream_key` | auto-generated | Private ingest key; **Regenerate** on the Dashboard creates a new one and applies it. |
| `kick.enabled` / `youtube.enabled` | `true` / `true` | Destination toggles (also live on the Dashboard). |
| `perf.queue_capacity` | `512` | Per-target packet queue bound before keyframe-aware dropping kicks in. |
| `perf.socket_buffer_kb` | `1024` | `SO_RCVBUF`/`SO_SNDBUF` per connection, in KiB. |
| `perf.reconnect_delay_ms` | `1000` | Wait before a destination reconnects (doubles up to 15 s). |

## Security Notes

- **Your stream keys stay on your machine.** They live only in the local config file and are never sent anywhere except the platform you configure. The UI masks them with per-field reveal toggles.
- The ingest server binds `127.0.0.1` by default — nothing outside your machine can push a stream to it. If you rebind to a LAN address, anyone who can reach that port and knows the key can stream into your relay.
- Relaybit is an RTMP relay, not a proxy or recorder: it holds no persistent connection of its own when idle, and quitting from the system tray tears down the ingest listener cleanly. Closing the window only hides it to the tray — the relay keeps running until you choose **Quit Relaybit**. If the tray is unavailable, closing the window exits normally.

## Performance Architecture

- **Zero transcoding (bit-exact passthrough):** raw FLV/RTMP media payloads are forwarded directly without decoding or re-encoding (<1% CPU at 1080p60 / 4K60).
- **Zero-copy fan-out (`bytes::Bytes`):** incoming media frames stay in reference-counted `Bytes` buffers and fan out to Kick and YouTube via O(1) atomic pointer clones.
- **Per-target isolation & keyframe-aware drop policy:** Kick and YouTube run in independent Tokio tasks with bounded queues. If one platform stalls, the other and OBS stay unaffected; dropped bursts resume cleanly on the next IDR/keyframe.
- **Native TLS (`tokio-rustls` + `ring` + `webpki-roots`):** full **RTMPS** support for Kick (Amazon IVS) and YouTube with zero OpenSSL system dependency.
- **Cached sequence headers (H.264/AVC, HEVC, AV1, AAC, Opus):** supports legacy FLV and Enhanced RTMP. Cached metadata and codec headers are injected immediately on reconnect or when toggling a target ON mid-stream.
- **Socket & syscall tuning:** `TCP_NODELAY`, 1 MiB `SO_RCVBUF`/`SO_SNDBUF`, TCP keepalives, and 64 KiB `BufWriter` micro-batch flushing (`try_recv` burst draining).
- **Lock-free telemetry:** per-frame counters use `AtomicU64` (`Ordering::Relaxed`) on the media hot path; UI updates fire only when metrics or state change.

## Building & Running

### Prerequisites

- Rust toolchain (`rustup`, Rust 1.88+ for Edition 2024 and let-chains)
- **Windows:** Visual Studio C++ Build Tools (`x86_64-pc-windows-msvc`). On GNU targets, see `anomalyco/rune`'s MSYS2 `dlltool` note.
- **Linux:** runtime packages `libxkbcommon0` and `libwayland-client0` (Debian/Ubuntu) or `libxkbcommon` and `wayland-client` (Fedora).
- **macOS:** Xcode Command Line Tools.

### Run

```bash
cargo run --release
```

### Run Unit & Headless Rune UI Tests

```bash
cargo test
```

### Headless UI Snapshots (Rune Tooling)

```bash
cargo run -- --snap dashboard.png --scene live
cargo run -- --snap config.png --scene config
cargo run -- --snap logs.png --scene logs
```

> Debug builds print a one-line first-frame perf note from Rune's tooling; release builds are silent. It measures app setup (config load) before the window opens — harmless by design.

## Troubleshooting

| Symptom | Likely cause & fix |
|---|---|
| OBS can't connect to `rtmp://127.0.0.1:1935/live` | Another RTMP server is on port 1935. Close it, or change **Port** under Advanced and use the new URL in OBS. |
| Header pill shows **ERROR** | The ingest port couldn't bind — check the Logs tab for the exact reason (port busy, permission denied). |
| A destination stuck on **CONNECTING** | Double-check the server URL and key on Setup; Kick requires `rtmps://`, YouTube accepts both. The Logs tab shows the handshake failure. |
| Destination flips to **RETRY #n** | The platform dropped or stalled the connection. Relaybit retries after **Reconnect delay** (default 1 s, doubling up to 15 s) and resumes from the next keyframe automatically. |
| A destination shows **KEY NEEDED** | Its toggle is ON but the stream key is empty — fill it on Setup and Save & Apply. |
| Stream plays on one platform, not the other | That target likely has a wrong key (see its card's error line) or the queue is saturating — raise **Queue capacity** under Advanced. |
| Firewall prompt on first launch | Windows Defender asks because Relaybit opens a listening port. Allow it on private networks; `127.0.0.1` never leaves the machine. |

## Release Notes

- Windows x86_64 is the first packaged target; Linux and macOS builds follow once CI coverage lands for them.
- Pinned Rune revision: `5b14bde0248acf2951ce6eb97020a12f47d10b15` (with matching `[patch.crates-io]` entries in `Cargo.toml`).

## License

[MIT](LICENSE)
