//! High-performance zero-copy RTMP/RTMPS relay engine.
//!
//! Architecture:
//! - One dedicated Tokio multi-threaded runtime off the Rune UI thread.
//! - Zero transcoding: raw FLV/RTMP payloads live in `Arc`-backed `bytes::Bytes`
//!   and fan out to Kick & YouTube via O(1) refcount clones.
//! - Isolated per-target bounded channels with keyframe-aware drop policy so a
//!   congested upstream never stalls OBS or healthy targets.
//! - Sequence headers (`onMetaData`, AVC/HEVC/AV1 video config, AAC/Opus audio config)
//!   are cached so targets can attach mid-stream or auto-reconnect seamlessly.
//! - Lock-free `AtomicU64` counters on the media hot path, sampled at 4 Hz for UI telemetry.

pub mod egress;
pub mod ingest;

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use rml_rtmp::sessions::StreamMetadata;
use rml_rtmp::time::RtmpTimestamp;
use rustls::RootCertStore;
use socket2::{SockRef, TcpKeepalive};
use tokio::net::TcpStream;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{mpsc, watch};

use crate::config::{AppConfig, ParsedRtmpUrl, PerfConfig, TargetConfig};

const MAX_LOG_ENTRIES: usize = 200;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TargetId {
    Kick,
    YouTube,
}

impl TargetId {
    pub const ALL: [TargetId; 2] = [TargetId::Kick, TargetId::YouTube];

    pub fn name(self) -> &'static str {
        match self {
            TargetId::Kick => "Kick",
            TargetId::YouTube => "YouTube",
        }
    }

    pub fn accent_hex(self) -> &'static str {
        match self {
            TargetId::Kick => "#53FC18",
            TargetId::YouTube => "#FF2E4D",
        }
    }
}

#[derive(Clone, Debug)]
pub enum MediaPacket {
    Metadata(Arc<StreamMetadata>),
    Video {
        timestamp: RtmpTimestamp,
        data: Bytes,
        is_keyframe: bool,
        is_seq_header: bool,
    },
    Audio {
        timestamp: RtmpTimestamp,
        data: Bytes,
        is_seq_header: bool,
    },
}

/// Inspects both legacy FLV video tags (H.264/AVC, legacy HEVC) and Enhanced RTMP
/// extended video headers (HEVC, AV1, VP9) for keyframe and sequence-header flags.
pub fn inspect_video_packet(data: &Bytes) -> (bool, bool) {
    let Some(&b0) = data.first() else {
        return (false, false);
    };
    let is_ex_header = (b0 & 0x80) != 0;
    if is_ex_header {
        // Enhanced RTMP spec: bit 7 = 1, bits 6..4 = FrameType, bits 3..0 = PacketType
        let frame_type = (b0 >> 4) & 0x07;
        let packet_type = b0 & 0x0F;
        let is_keyframe = frame_type == 1;
        let is_seq_header = packet_type == 0; // PacketType::SequenceStart
        (is_keyframe, is_seq_header)
    } else {
        // Legacy FLV: bits 7..4 = FrameType, bits 3..0 = CodecID
        let frame_type = (b0 >> 4) & 0x0F;
        let codec_id = b0 & 0x0F;
        let is_keyframe = frame_type == 1;
        let is_seq_header = (codec_id == 7 || codec_id == 12) && data.get(1).copied() == Some(0);
        (is_keyframe, is_seq_header)
    }
}

/// Inspects legacy FLV AAC tags and Enhanced RTMP audio headers for sequence headers.
pub fn inspect_audio_packet(data: &Bytes) -> bool {
    let Some(&b0) = data.first() else {
        return false;
    };
    let sound_format = (b0 >> 4) & 0x0F;
    match sound_format {
        10 => data.get(1).copied() == Some(0), // AAC sequence header
        9 => (b0 & 0x0F) == 0,                 // Enhanced RTMP AudioPacketType::SequenceStart
        _ => false,
    }
}

#[derive(Default, Clone, Debug)]
pub struct CachedHeaders {
    pub metadata: Option<Arc<StreamMetadata>>,
    pub video_seq_header: Option<Bytes>,
    pub audio_seq_header: Option<Bytes>,
    pub stream_summary: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IngestStatus {
    Stopped,
    Listening,
    Live { peer: String },
    Error(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TargetStatus {
    Disabled,
    Standby,
    Connecting,
    Live,
    Reconnecting { attempt: u32 },
    Error(String),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogLevel {
    Info,
    Warn,
    Error,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogEntry {
    pub seq: u64,
    pub timestamp: String,
    pub level: LogLevel,
    pub source: String,
    pub message: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct IngestTelemetry {
    pub status: IngestStatus,
    pub bitrate_kbps: f64,
    pub total_bytes: u64,
    pub video_frames: u64,
    pub audio_frames: u64,
    pub uptime_secs: u64,
    pub stream_summary: Option<String>,
}

impl Default for IngestTelemetry {
    fn default() -> Self {
        Self {
            status: IngestStatus::Stopped,
            bitrate_kbps: 0.0,
            total_bytes: 0,
            video_frames: 0,
            audio_frames: 0,
            uptime_secs: 0,
            stream_summary: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct TargetTelemetry {
    pub id: TargetId,
    pub enabled: bool,
    pub configured: bool,
    pub status: TargetStatus,
    pub bitrate_kbps: f64,
    pub total_bytes: u64,
    pub frames_sent: u64,
    pub dropped_frames: u64,
    pub reconnects: u32,
    pub uptime_secs: u64,
    pub last_error: Option<String>,
}

impl TargetTelemetry {
    pub fn new(id: TargetId, cfg: &TargetConfig) -> Self {
        let configured = cfg.is_configured();
        let status = if !cfg.enabled {
            TargetStatus::Disabled
        } else {
            TargetStatus::Standby
        };
        Self {
            id,
            enabled: cfg.enabled,
            configured,
            status,
            bitrate_kbps: 0.0,
            total_bytes: 0,
            frames_sent: 0,
            dropped_frames: 0,
            reconnects: 0,
            uptime_secs: 0,
            last_error: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct RelaySnapshot {
    pub ingest: IngestTelemetry,
    pub kick: TargetTelemetry,
    pub youtube: TargetTelemetry,
    pub logs: Vec<LogEntry>,
}

impl RelaySnapshot {
    pub fn from_config(cfg: &AppConfig) -> Self {
        Self {
            ingest: IngestTelemetry::default(),
            kick: TargetTelemetry::new(TargetId::Kick, &cfg.kick),
            youtube: TargetTelemetry::new(TargetId::YouTube, &cfg.youtube),
            logs: Vec::new(),
        }
    }
}

/// Lock-free hot-path counters for local ingest.
#[derive(Default)]
pub struct AtomicIngestCounters {
    pub bytes_in: AtomicU64,
    pub video_frames: AtomicU64,
    pub audio_frames: AtomicU64,
}

impl AtomicIngestCounters {
    pub fn reset(&self) {
        self.bytes_in.store(0, Ordering::Relaxed);
        self.video_frames.store(0, Ordering::Relaxed);
        self.audio_frames.store(0, Ordering::Relaxed);
    }
}

/// Lock-free hot-path counters for a single egress target.
#[derive(Default)]
pub struct AtomicTargetCounters {
    pub bytes_out: AtomicU64,
    pub frames_sent: AtomicU64,
    pub dropped_frames: AtomicU64,
}

impl AtomicTargetCounters {
    pub fn reset(&self) {
        self.bytes_out.store(0, Ordering::Relaxed);
        self.frames_sent.store(0, Ordering::Relaxed);
        self.dropped_frames.store(0, Ordering::Relaxed);
    }
}

/// Active fan-out sink for one target.
pub struct TargetSink {
    pub id: TargetId,
    pub tx: mpsc::Sender<MediaPacket>,
    pub counters: Arc<AtomicTargetCounters>,
    pub awaiting_keyframe: AtomicBool,
    /// Set when the bounded queue overflowed and a critical packet (metadata or a
    /// codec sequence header) could not be enqueued. The egress worker watches this
    /// flag and reconnects so the cached headers are re-injected in order.
    pub overflowed: Arc<AtomicBool>,
}

/// Zero-copy packet distribution hub shared between ingest and egress workers.
#[derive(Default)]
pub struct FanoutHub {
    sinks: RwLock<Vec<Arc<TargetSink>>>,
}

impl FanoutHub {
    pub fn register(&self, sink: Arc<TargetSink>) {
        if let Ok(mut guard) = self.sinks.write() {
            guard.retain(|s| s.id != sink.id);
            guard.push(sink);
        }
    }

    pub fn unregister(&self, id: TargetId) {
        if let Ok(mut guard) = self.sinks.write() {
            guard.retain(|s| s.id != id);
        }
    }

    /// Fans out a media packet to all active targets with zero payload copying.
    /// Backpressure on one target never blocks OBS or other targets.
    pub fn broadcast(&self, packet: MediaPacket) {
        let Ok(guard) = self.sinks.read() else {
            return;
        };
        if guard.is_empty() {
            return;
        }
        for sink in guard.iter() {
            let critical = matches!(
                packet,
                MediaPacket::Metadata(_)
                    | MediaPacket::Video {
                        is_seq_header: true,
                        ..
                    }
                    | MediaPacket::Audio {
                        is_seq_header: true,
                        ..
                    }
            );

            if !critical && sink.awaiting_keyframe.load(Ordering::Relaxed) {
                match packet {
                    MediaPacket::Video {
                        is_keyframe: true, ..
                    } => {
                        sink.awaiting_keyframe.store(false, Ordering::Relaxed);
                    }
                    MediaPacket::Video { .. } => {
                        sink.counters.dropped_frames.fetch_add(1, Ordering::Relaxed);
                        continue;
                    }
                    _ => {}
                }
            }

            match sink.tx.try_send(packet.clone()) {
                Ok(()) => {}
                Err(TrySendError::Full(_)) => {
                    sink.counters.dropped_frames.fetch_add(1, Ordering::Relaxed);
                    if critical {
                        // A metadata or sequence-header packet was lost. The target
                        // can only recover by reconnecting, which re-injects the
                        // cached headers before the next keyframe.
                        sink.overflowed.store(true, Ordering::Relaxed);
                    }
                    sink.awaiting_keyframe.store(true, Ordering::Relaxed);
                }
                Err(TrySendError::Closed(_)) => {}
            }
        }
    }
}

/// Shared runtime state synchronized between ingest, egress, and the telemetry ticker.
pub struct SharedState {
    pub config: RwLock<AppConfig>,
    pub headers: RwLock<CachedHeaders>,
    pub fanout: FanoutHub,
    pub ingest_counters: AtomicIngestCounters,
    pub kick_counters: Arc<AtomicTargetCounters>,
    pub youtube_counters: Arc<AtomicTargetCounters>,
    pub ingest_status: RwLock<IngestStatus>,
    pub ingest_started_at: RwLock<Option<Instant>>,
    pub kick_status: RwLock<TargetStatus>,
    pub kick_started_at: RwLock<Option<Instant>>,
    pub kick_reconnects: AtomicU64,
    pub kick_last_error: RwLock<Option<String>>,
    pub youtube_status: RwLock<TargetStatus>,
    pub youtube_started_at: RwLock<Option<Instant>>,
    pub youtube_reconnects: AtomicU64,
    pub youtube_last_error: RwLock<Option<String>>,
    pub logs: Mutex<(u64, VecDeque<LogEntry>)>,
    pub tls_config: Arc<rustls::ClientConfig>,
    pub dirty: AtomicBool,
    /// True while an ingest connection owns the publish slot. Checked/claimed
    /// atomically when a publish request arrives so two OBS connections can never
    /// interleave media into the same fan-out.
    pub publishing: AtomicBool,
    /// Monotonic id assigned to each accepted publish session. Carried through
    /// `IngestEvent` so a late `StreamEnded` from an old connection cannot tear
    /// down a newer live session.
    pub stream_seq: AtomicU64,
}

impl SharedState {
    pub fn new(config: AppConfig) -> Arc<Self> {
        let kick_status = if config.kick.enabled {
            TargetStatus::Standby
        } else {
            TargetStatus::Disabled
        };
        let youtube_status = if config.youtube.enabled {
            TargetStatus::Standby
        } else {
            TargetStatus::Disabled
        };
        Arc::new(Self {
            config: RwLock::new(config),
            headers: RwLock::new(CachedHeaders::default()),
            fanout: FanoutHub::default(),
            ingest_counters: AtomicIngestCounters::default(),
            kick_counters: Arc::new(AtomicTargetCounters::default()),
            youtube_counters: Arc::new(AtomicTargetCounters::default()),
            ingest_status: RwLock::new(IngestStatus::Stopped),
            ingest_started_at: RwLock::new(None),
            kick_status: RwLock::new(kick_status),
            kick_started_at: RwLock::new(None),
            kick_reconnects: AtomicU64::new(0),
            kick_last_error: RwLock::new(None),
            youtube_status: RwLock::new(youtube_status),
            youtube_started_at: RwLock::new(None),
            youtube_reconnects: AtomicU64::new(0),
            youtube_last_error: RwLock::new(None),
            logs: Mutex::new((0, VecDeque::with_capacity(MAX_LOG_ENTRIES))),
            tls_config: build_tls_config(),
            dirty: AtomicBool::new(true),
            publishing: AtomicBool::new(false),
            stream_seq: AtomicU64::new(0),
        })
    }

    pub fn mark_dirty(&self) {
        self.dirty.store(true, Ordering::Release);
    }

    pub fn log(&self, level: LogLevel, source: impl Into<String>, message: impl Into<String>) {
        if let Ok(mut guard) = self.logs.lock() {
            guard.0 = guard.0.wrapping_add(1);
            let seq = guard.0;
            if guard.1.len() >= MAX_LOG_ENTRIES {
                guard.1.pop_front();
            }
            guard.1.push_back(LogEntry {
                seq,
                timestamp: current_hms(),
                level,
                source: source.into(),
                message: message.into(),
            });
            self.mark_dirty();
        }
    }

    pub fn clear_logs(&self) {
        if let Ok(mut guard) = self.logs.lock() {
            guard.1.clear();
            self.mark_dirty();
        }
    }

    pub fn target_counters(&self, id: TargetId) -> Arc<AtomicTargetCounters> {
        match id {
            TargetId::Kick => Arc::clone(&self.kick_counters),
            TargetId::YouTube => Arc::clone(&self.youtube_counters),
        }
    }

    pub fn set_ingest_status(&self, status: IngestStatus) {
        let is_live = matches!(status, IngestStatus::Live { .. });
        if let Ok(mut g) = self.ingest_status.write() {
            *g = status;
        }
        if let Ok(mut started) = self.ingest_started_at.write() {
            if is_live {
                if started.is_none() {
                    *started = Some(Instant::now());
                }
            } else {
                *started = None;
            }
        }
        self.mark_dirty();
    }

    pub fn set_target_status(&self, id: TargetId, status: TargetStatus, error: Option<String>) {
        let is_live = matches!(status, TargetStatus::Live);
        let (st_lock, started_lock, err_lock) = match id {
            TargetId::Kick => (
                &self.kick_status,
                &self.kick_started_at,
                &self.kick_last_error,
            ),
            TargetId::YouTube => (
                &self.youtube_status,
                &self.youtube_started_at,
                &self.youtube_last_error,
            ),
        };
        if let Ok(mut g) = st_lock.write() {
            *g = status;
        }
        if let Ok(mut started) = started_lock.write() {
            if is_live {
                if started.is_none() {
                    *started = Some(Instant::now());
                }
            } else {
                *started = None;
            }
        }
        if let Ok(mut err) = err_lock.write()
            && (error.is_some() || is_live)
        {
            *err = error;
        }
        self.mark_dirty();
    }

    pub fn inc_reconnect(&self, id: TargetId) -> u32 {
        let counter = match id {
            TargetId::Kick => &self.kick_reconnects,
            TargetId::YouTube => &self.youtube_reconnects,
        };
        let n = counter.fetch_add(1, Ordering::Relaxed) + 1;
        self.mark_dirty();
        n as u32
    }

    pub fn reset_target_stats(&self, id: TargetId) {
        self.target_counters(id).reset();
        match id {
            TargetId::Kick => {
                self.kick_reconnects.store(0, Ordering::Relaxed);
                if let Ok(mut e) = self.kick_last_error.write() {
                    *e = None;
                }
            }
            TargetId::YouTube => {
                self.youtube_reconnects.store(0, Ordering::Relaxed);
                if let Ok(mut e) = self.youtube_last_error.write() {
                    *e = None;
                }
            }
        }
        self.mark_dirty();
    }

    pub fn is_ingest_live(&self) -> bool {
        self.ingest_status
            .read()
            .is_ok_and(|s| matches!(*s, IngestStatus::Live { .. }))
    }
}

/// Commands sent from the Rune UI thread to the background Tokio relay coordinator.
pub enum EngineCommand {
    StartIngest,
    StopIngest,
    UpdateConfig(Box<AppConfig>),
    ToggleTarget { id: TargetId, enabled: bool },
    ClearLogs,
    Shutdown,
}

/// Internal lifecycle signals from the local ingest server to the coordinator.
pub enum IngestEvent {
    StreamStarted { peer: String, generation: u64 },
    StreamEnded { generation: u64 },
}

struct RunningTarget {
    stop_tx: watch::Sender<bool>,
    config: TargetConfig,
    perf: PerfConfig,
}

struct Coordinator {
    shared: Arc<SharedState>,
    ingest_stop: Option<watch::Sender<bool>>,
    ingest_task: Option<tokio::task::JoinHandle<()>>,
    ingest_event_tx: mpsc::UnboundedSender<IngestEvent>,
    targets: [Option<RunningTarget>; 2],
    stream_active: bool,
    /// Generation of the ingest session currently owning the targets (0 = none).
    active_generation: u64,
}

impl Coordinator {
    fn target_slot(&mut self, id: TargetId) -> &mut Option<RunningTarget> {
        match id {
            TargetId::Kick => &mut self.targets[0],
            TargetId::YouTube => &mut self.targets[1],
        }
    }

    /// Clears the ingest slot once the background server task has exited on its own
    /// (e.g. the port could not be bound), so `Start` can try again.
    fn reap_ingest(&mut self) {
        if self.ingest_task.as_ref().is_some_and(|h| h.is_finished()) {
            self.ingest_task = None;
            self.ingest_stop = None;
        }
    }

    async fn start_ingest(&mut self) {
        self.reap_ingest();
        if self.ingest_stop.is_some() {
            return;
        }
        // Wait for a previous server task to release the listener before rebinding.
        if let Some(handle) = self.ingest_task.take() {
            let _ = handle.await;
        }
        let (stop_tx, stop_rx) = watch::channel(false);
        self.ingest_stop = Some(stop_tx);
        let shared = Arc::clone(&self.shared);
        let event_tx = self.ingest_event_tx.clone();
        self.ingest_task = Some(tokio::spawn(async move {
            ingest::run_ingest_server(shared, event_tx, stop_rx).await;
        }));
    }

    async fn stop_ingest(&mut self) {
        if let Some(tx) = self.ingest_stop.take() {
            let _ = tx.send(true);
        }
        if let Some(handle) = self.ingest_task.take() {
            let _ = handle.await;
        }
        self.stream_active = false;
        self.active_generation = 0;
        self.shared.publishing.store(false, Ordering::Release);
        self.stop_all_targets();
        self.shared.set_ingest_status(IngestStatus::Stopped);
        self.shared
            .log(LogLevel::Info, "Ingest", "Local RTMP server stopped");
    }

    fn stop_target(&mut self, id: TargetId) {
        if let Some(running) = self.target_slot(id).take() {
            let _ = running.stop_tx.send(true);
        }
        self.shared.fanout.unregister(id);
        let enabled = self
            .shared
            .config
            .read()
            .map(|c| match id {
                TargetId::Kick => c.kick.enabled,
                TargetId::YouTube => c.youtube.enabled,
            })
            .unwrap_or(false);
        let next = if enabled {
            TargetStatus::Standby
        } else {
            TargetStatus::Disabled
        };
        self.shared.set_target_status(id, next, None);
    }

    fn stop_all_targets(&mut self) {
        for id in TargetId::ALL {
            self.stop_target(id);
        }
    }

    fn sync_target(&mut self, id: TargetId) {
        let (target_cfg, perf_cfg) = match self.shared.config.read() {
            Ok(cfg) => {
                let t = match id {
                    TargetId::Kick => cfg.kick.clone(),
                    TargetId::YouTube => cfg.youtube.clone(),
                };
                (t, cfg.perf.clone())
            }
            Err(_) => return,
        };

        if !self.stream_active {
            self.stop_target(id);
            return;
        }

        if !target_cfg.enabled {
            self.stop_target(id);
            return;
        }

        if !target_cfg.is_configured() {
            // Enabled but incomplete: surface as KEY NEEDED (Standby + unconfigured),
            // not as a hard error, and drop any stale error/stats from a previous run.
            self.stop_target(id);
            self.shared.reset_target_stats(id);
            return;
        }

        if let Err(e) = ParsedRtmpUrl::parse(&target_cfg.server_url) {
            self.stop_target(id);
            self.shared.reset_target_stats(id);
            self.shared
                .log(LogLevel::Error, id.name(), format!("Invalid URL: {e}"));
            self.shared
                .set_target_status(id, TargetStatus::Error(e.clone()), Some(e));
            return;
        }

        let already_same = self
            .target_slot(id)
            .as_ref()
            .is_some_and(|r| r.config == target_cfg && r.perf == perf_cfg);
        if already_same {
            return;
        }

        // Restart target with fresh config (supports hot config updates mid-stream).
        self.stop_target(id);
        self.shared.reset_target_stats(id);

        let (pkt_tx, pkt_rx) = mpsc::channel(perf_cfg.queue_capacity);
        let overflowed = Arc::new(AtomicBool::new(false));
        let sink = Arc::new(TargetSink {
            id,
            tx: pkt_tx,
            counters: self.shared.target_counters(id),
            awaiting_keyframe: AtomicBool::new(false),
            overflowed: Arc::clone(&overflowed),
        });
        self.shared.fanout.register(sink);

        let (stop_tx, stop_rx) = watch::channel(false);
        *self.target_slot(id) = Some(RunningTarget {
            stop_tx,
            config: target_cfg.clone(),
            perf: perf_cfg.clone(),
        });

        let shared = Arc::clone(&self.shared);
        tokio::spawn(async move {
            egress::run_target_worker(
                id, target_cfg, perf_cfg, shared, pkt_rx, stop_rx, overflowed,
            )
            .await;
        });
    }

    fn sync_all_targets(&mut self) {
        for id in TargetId::ALL {
            self.sync_target(id);
        }
    }

    async fn apply_config(&mut self, new_cfg: AppConfig) {
        let ingest_changed = self
            .shared
            .config
            .read()
            .map(|old| {
                old.ingest.bind_addr != new_cfg.ingest.bind_addr
                    || old.ingest.port != new_cfg.ingest.port
            })
            .unwrap_or(true);

        if let Ok(mut guard) = self.shared.config.write() {
            *guard = new_cfg;
        }
        self.shared.mark_dirty();

        let ingest_failed = self
            .shared
            .ingest_status
            .read()
            .is_ok_and(|s| matches!(*s, IngestStatus::Error(_)));
        if ingest_changed && (self.ingest_stop.is_some() || ingest_failed) {
            self.shared.log(
                LogLevel::Info,
                "Config",
                "Ingest address or port changed; restarting local RTMP server",
            );
            self.stop_ingest().await;
            self.start_ingest().await;
        } else {
            self.sync_all_targets();
        }
    }
}

/// Spawns the dedicated Tokio multi-threaded relay engine on its own OS thread.
pub fn spawn_engine(
    initial_config: AppConfig,
    on_snapshot: impl Fn(RelaySnapshot) + Send + Sync + 'static,
) -> mpsc::UnboundedSender<EngineCommand> {
    let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel::<EngineCommand>();
    let on_snapshot = Arc::new(on_snapshot);

    let _ = std::thread::Builder::new()
        .name("relaybit-engine".to_owned())
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .thread_name("relay-worker")
                .build()
                .expect("build Tokio runtime");

            rt.block_on(async move {
                let shared = SharedState::new(initial_config.clone());
                let (ingest_event_tx, mut ingest_event_rx) = mpsc::unbounded_channel();

                let mut coord = Coordinator {
                    shared: Arc::clone(&shared),
                    ingest_stop: None,
                    ingest_task: None,
                    ingest_event_tx,
                    targets: [None, None],
                    stream_active: false,
                    active_generation: 0,
                };

                if initial_config.ingest.auto_start {
                    coord.start_ingest().await;
                }

                // Telemetry sampler: runs at 4 Hz, reads lock-free atomics, notifies UI only on changes.
                let mut tick = tokio::time::interval(Duration::from_millis(250));
                tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

                let mut prev_ingest_bytes = 0u64;
                let mut prev_kick_bytes = 0u64;
                let mut prev_yt_bytes = 0u64;
                let mut ema_ingest_kbps = 0.0f64;
                let mut ema_kick_kbps = 0.0f64;
                let mut ema_yt_kbps = 0.0f64;
                let mut last_sample = Instant::now();
                let mut last_snapshot: Option<RelaySnapshot> = None;

                loop {
                    tokio::select! {
                        Some(cmd) = cmd_rx.recv() => {
                            match cmd {
                                EngineCommand::StartIngest => coord.start_ingest().await,
                                EngineCommand::StopIngest => coord.stop_ingest().await,
                                EngineCommand::UpdateConfig(cfg) => coord.apply_config(*cfg).await,
                                EngineCommand::ToggleTarget { id, enabled } => {
                                    if let Ok(mut cfg) = coord.shared.config.write() {
                                        match id {
                                            TargetId::Kick => cfg.kick.enabled = enabled,
                                            TargetId::YouTube => cfg.youtube.enabled = enabled,
                                        }
                                        let _ = cfg.save();
                                    }
                                    coord.shared.log(
                                        LogLevel::Info,
                                        id.name(),
                                        if enabled { "Target enabled" } else { "Target disabled" },
                                    );
                                    coord.sync_target(id);
                                }
                                EngineCommand::ClearLogs => coord.shared.clear_logs(),
                                EngineCommand::Shutdown => {
                                    coord.stop_ingest().await;
                                    break;
                                }
                            }
                        }

                        Some(ev) = ingest_event_rx.recv() => {
                            match ev {
                                IngestEvent::StreamStarted { peer, generation } => {
                                    if generation <= coord.active_generation {
                                        // A stale start from an older session; ignore it.
                                        continue;
                                    }
                                    coord.active_generation = generation;
                                    coord.stream_active = true;
                                    coord.shared.set_ingest_status(IngestStatus::Live { peer });
                                    // A fresh OBS session starts with a clean slate: stale
                                    // RETRY counters from the last stream would mislead.
                                    coord.shared.kick_reconnects.store(0, Ordering::Relaxed);
                                    coord
                                        .shared
                                        .youtube_reconnects
                                        .store(0, Ordering::Relaxed);
                                    coord.sync_all_targets();
                                }
                                IngestEvent::StreamEnded { generation } => {
                                    if generation != coord.active_generation {
                                        // A late end event from a superseded session must not
                                        // tear down the stream that replaced it.
                                        continue;
                                    }
                                    coord.active_generation = 0;
                                    coord.stream_active = false;
                                    coord.stop_all_targets();
                                    if coord.ingest_stop.is_some() {
                                        coord.shared.set_ingest_status(IngestStatus::Listening);
                                    }
                                }
                            }
                        }

                        _ = tick.tick() => {
                            // Notice an ingest task that exited on its own (e.g. bind
                            // failure) so the Start button can retry.
                            coord.reap_ingest();
                            let now = Instant::now();
                            let dt = now.duration_since(last_sample).as_secs_f64().max(0.05);
                            last_sample = now;

                            let cur_in = shared.ingest_counters.bytes_in.load(Ordering::Relaxed);
                            let cur_kick = shared.kick_counters.bytes_out.load(Ordering::Relaxed);
                            let cur_yt = shared.youtube_counters.bytes_out.load(Ordering::Relaxed);

                            let raw_in = cur_in.saturating_sub(prev_ingest_bytes) as f64 * 8.0 / (dt * 1000.0);
                            let raw_kick = cur_kick.saturating_sub(prev_kick_bytes) as f64 * 8.0 / (dt * 1000.0);
                            let raw_yt = cur_yt.saturating_sub(prev_yt_bytes) as f64 * 8.0 / (dt * 1000.0);

                            prev_ingest_bytes = cur_in;
                            prev_kick_bytes = cur_kick;
                            prev_yt_bytes = cur_yt;

                            ema_ingest_kbps = smooth_kbps(ema_ingest_kbps, raw_in, shared.is_ingest_live());
                            ema_kick_kbps = smooth_kbps(ema_kick_kbps, raw_kick, coord.targets[0].is_some());
                            ema_yt_kbps = smooth_kbps(ema_yt_kbps, raw_yt, coord.targets[1].is_some());

                            let is_active = shared.is_ingest_live()
                                || coord.targets[0].is_some()
                                || coord.targets[1].is_some();
                            let was_dirty = shared.dirty.swap(false, Ordering::AcqRel);

                            if !is_active && !was_dirty && last_snapshot.is_some() {
                                continue;
                            }

                            let snap = build_snapshot(
                                &shared,
                                ema_ingest_kbps,
                                ema_kick_kbps,
                                ema_yt_kbps,
                            );

                            if last_snapshot.as_ref() != Some(&snap) {
                                last_snapshot = Some(snap.clone());
                                (on_snapshot)(snap);
                            }
                        }
                    }
                }
            });
        });

    cmd_tx
}

fn smooth_kbps(prev: f64, sample: f64, active: bool) -> f64 {
    if !active {
        return 0.0;
    }
    if prev <= 0.1 {
        sample
    } else {
        prev * 0.65 + sample * 0.35
    }
}

fn build_snapshot(
    shared: &SharedState,
    ingest_kbps: f64,
    kick_kbps: f64,
    yt_kbps: f64,
) -> RelaySnapshot {
    let cfg = shared.config.read().map(|g| g.clone()).unwrap_or_default();
    let ingest_status = shared
        .ingest_status
        .read()
        .map(|g| g.clone())
        .unwrap_or(IngestStatus::Stopped);
    let ingest_uptime = shared
        .ingest_started_at
        .read()
        .ok()
        .and_then(|g| g.map(|t| t.elapsed().as_secs()))
        .unwrap_or(0);
    let summary = shared
        .headers
        .read()
        .ok()
        .and_then(|h| h.stream_summary.clone());

    let ingest = IngestTelemetry {
        status: ingest_status,
        bitrate_kbps: (ingest_kbps * 10.0).round() / 10.0,
        total_bytes: shared.ingest_counters.bytes_in.load(Ordering::Relaxed),
        video_frames: shared.ingest_counters.video_frames.load(Ordering::Relaxed),
        audio_frames: shared.ingest_counters.audio_frames.load(Ordering::Relaxed),
        uptime_secs: ingest_uptime,
        stream_summary: summary,
    };

    let kick = TargetTelemetry {
        id: TargetId::Kick,
        enabled: cfg.kick.enabled,
        configured: cfg.kick.is_configured(),
        status: shared
            .kick_status
            .read()
            .map(|g| g.clone())
            .unwrap_or(TargetStatus::Standby),
        bitrate_kbps: (kick_kbps * 10.0).round() / 10.0,
        total_bytes: shared.kick_counters.bytes_out.load(Ordering::Relaxed),
        frames_sent: shared.kick_counters.frames_sent.load(Ordering::Relaxed),
        dropped_frames: shared.kick_counters.dropped_frames.load(Ordering::Relaxed),
        reconnects: shared.kick_reconnects.load(Ordering::Relaxed) as u32,
        uptime_secs: shared
            .kick_started_at
            .read()
            .ok()
            .and_then(|g| g.map(|t| t.elapsed().as_secs()))
            .unwrap_or(0),
        last_error: shared.kick_last_error.read().ok().and_then(|g| g.clone()),
    };

    let youtube = TargetTelemetry {
        id: TargetId::YouTube,
        enabled: cfg.youtube.enabled,
        configured: cfg.youtube.is_configured(),
        status: shared
            .youtube_status
            .read()
            .map(|g| g.clone())
            .unwrap_or(TargetStatus::Standby),
        bitrate_kbps: (yt_kbps * 10.0).round() / 10.0,
        total_bytes: shared.youtube_counters.bytes_out.load(Ordering::Relaxed),
        frames_sent: shared.youtube_counters.frames_sent.load(Ordering::Relaxed),
        dropped_frames: shared
            .youtube_counters
            .dropped_frames
            .load(Ordering::Relaxed),
        reconnects: shared.youtube_reconnects.load(Ordering::Relaxed) as u32,
        uptime_secs: shared
            .youtube_started_at
            .read()
            .ok()
            .and_then(|g| g.map(|t| t.elapsed().as_secs()))
            .unwrap_or(0),
        last_error: shared
            .youtube_last_error
            .read()
            .ok()
            .and_then(|g| g.clone()),
    };

    let logs = shared
        .logs
        .lock()
        .map(|g| g.1.iter().cloned().collect())
        .unwrap_or_default();

    RelaySnapshot {
        ingest,
        kick,
        youtube,
        logs,
    }
}

/// Applies low-latency, high-throughput TCP socket options (`TCP_NODELAY`,
/// large OS send/receive buffers, and TCP keepalive).
pub fn tune_tcp_socket(stream: &TcpStream, buffer_kb: usize) {
    let _ = stream.set_nodelay(true);
    let sock = SockRef::from(stream);
    let bytes = buffer_kb.saturating_mul(1024);
    let _ = sock.set_recv_buffer_size(bytes);
    let _ = sock.set_send_buffer_size(bytes);
    let keepalive = TcpKeepalive::new()
        .with_time(Duration::from_secs(15))
        .with_interval(Duration::from_secs(5));
    let _ = sock.set_tcp_keepalive(&keepalive);
}

/// Shared TLS client configuration with Mozilla WebPKI roots and `ring` crypto provider.
fn build_tls_config() -> Arc<rustls::ClientConfig> {
    let mut roots = RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    // `ring` is the deliberate choice here (no CMake/NASM build deps, matching rune); the
    // deprecation is about post-quantum KEX, which RTMP servers don't offer anyway.
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("valid TLS protocol versions")
        .with_root_certificates(roots)
        .with_no_client_auth();
    Arc::new(config)
}

fn current_hms() -> String {
    chrono::Local::now().format("%H:%M:%S").to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_legacy_avc_keyframe_and_seq_header() {
        // AVC keyframe sequence header: 0x17 0x00 ...
        let seq = Bytes::from_static(&[0x17, 0x00, 0x00, 0x00, 0x00]);
        assert_eq!(inspect_video_packet(&seq), (true, true));

        // AVC keyframe NALU: 0x17 0x01 ...
        let idr = Bytes::from_static(&[0x17, 0x01, 0x00, 0x00, 0x00]);
        assert_eq!(inspect_video_packet(&idr), (true, false));

        // AVC interframe: 0x27 0x01 ...
        let inter = Bytes::from_static(&[0x27, 0x01, 0x00, 0x00, 0x00]);
        assert_eq!(inspect_video_packet(&inter), (false, false));
    }

    #[test]
    fn detects_enhanced_rtmp_hevc_av1() {
        // ExHeader=1 (0x80) | FrameType=1 (0x10) | PacketType=0 SequenceStart
        let seq = Bytes::from_static(&[0x90, b'h', b'v', b'c', b'1']);
        assert_eq!(inspect_video_packet(&seq), (true, true));

        // ExHeader=1 | FrameType=1 | PacketType=1 CodedFrames
        let idr = Bytes::from_static(&[0x91, b'a', b'v', b'0', b'1']);
        assert_eq!(inspect_video_packet(&idr), (true, false));

        // ExHeader=1 | FrameType=2 (inter) | PacketType=3 CodedFramesX
        let inter = Bytes::from_static(&[0xA3, b'a', b'v', b'0', b'1']);
        assert_eq!(inspect_video_packet(&inter), (false, false));
    }

    #[test]
    fn detects_audio_sequence_headers() {
        // AAC sequence header: SoundFormat=10 (0xA0), AACPacketType=0
        assert!(inspect_audio_packet(&Bytes::from_static(&[
            0xAF, 0x00, 0x11, 0x90
        ])));
        // AAC raw frame: SoundFormat=10, AACPacketType=1
        assert!(!inspect_audio_packet(&Bytes::from_static(&[
            0xAF, 0x01, 0x21, 0x10
        ])));
        // Enhanced RTMP Audio SequenceStart: SoundFormat=9 (0x90), PacketType=0
        assert!(inspect_audio_packet(&Bytes::from_static(&[
            0x90, b'O', b'p', b'u', b's'
        ])));
    }

    #[test]
    fn critical_packet_on_full_queue_marks_sink_for_reconnect() {
        let hub = FanoutHub::default();
        let (tx, _rx) = mpsc::channel(1);
        let overflowed = Arc::new(AtomicBool::new(false));
        hub.register(Arc::new(TargetSink {
            id: TargetId::Kick,
            tx,
            counters: Arc::new(AtomicTargetCounters::default()),
            awaiting_keyframe: AtomicBool::new(false),
            overflowed: Arc::clone(&overflowed),
        }));

        // Fill the single queue slot with a regular inter frame.
        hub.broadcast(MediaPacket::Video {
            timestamp: RtmpTimestamp::new(0),
            data: Bytes::from_static(&[0x27, 0x01]),
            is_keyframe: false,
            is_seq_header: false,
        });
        assert!(!overflowed.load(Ordering::Relaxed));

        // A sequence header that cannot be queued must request a reconnect so the
        // cached headers get re-injected instead of being silently lost.
        hub.broadcast(MediaPacket::Video {
            timestamp: RtmpTimestamp::new(1),
            data: Bytes::from_static(&[0x17, 0x00]),
            is_keyframe: true,
            is_seq_header: true,
        });
        assert!(overflowed.load(Ordering::Relaxed));
    }
}
