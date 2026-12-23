//! Native GPU-rendered Rune UI (`anomalyco/rune` + `rune-kit`) for Relaybit.
//! Designed as a streamlined 9:16 portrait broadcast control surface (432x768).

use rune::color::hex;
use rune::{
    Color, Cx, El, ScrollSpec, TextEdit, TextStyle, Tx, col, el, oklch, oklcha, row, spacer, text,
};
use rune_kit::{
    Badge, BadgeVariant, Button, ButtonVariant, Callout, CalloutVariant, Collapsible, ControlSize,
    Divider, Field, IconButton, IconButtonVariant, Kit, SegmentedControl, Switch, TextInput,
    WindowTitlebar,
};
use tokio::sync::mpsc::UnboundedSender;

use crate::config::{
    AppConfig, DEFAULT_YOUTUBE_RTMP_URL, DEFAULT_YOUTUBE_RTMPS_URL, ParsedRtmpUrl,
    generate_stream_key,
};
use crate::relay::{
    EngineCommand, IngestStatus, IngestTelemetry, LogEntry, LogLevel, RelaySnapshot, TargetId,
    TargetStatus, TargetTelemetry,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum Tab {
    #[default]
    Dashboard,
    Config,
    Logs,
}

/// Which severity levels the Logs tab shows.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum LogFilter {
    #[default]
    All,
    Warnings,
    Errors,
}

impl LogFilter {
    fn index(self) -> usize {
        match self {
            LogFilter::All => 0,
            LogFilter::Warnings => 1,
            LogFilter::Errors => 2,
        }
    }

    fn from_index(i: usize) -> Self {
        match i {
            0 => LogFilter::All,
            1 => LogFilter::Warnings,
            _ => LogFilter::Errors,
        }
    }

    fn accepts(self, level: LogLevel) -> bool {
        match self {
            LogFilter::All => true,
            LogFilter::Warnings => matches!(level, LogLevel::Warn | LogLevel::Error),
            LogFilter::Errors => level == LogLevel::Error,
        }
    }
}

/// The window's own caption controls, drawn as macOS traffic lights in the titlebar.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WindowButton {
    Close,
    Minimize,
    Zoom,
}

impl Tab {
    fn index(self) -> usize {
        match self {
            Tab::Dashboard => 0,
            Tab::Config => 1,
            Tab::Logs => 2,
        }
    }

    fn from_index(i: usize) -> Self {
        match i {
            0 => Tab::Dashboard,
            1 => Tab::Config,
            _ => Tab::Logs,
        }
    }
}

pub struct UiState {
    pub tab: Tab,
    pub log_filter: LogFilter,
    pub config: AppConfig,
    pub snapshot: RelaySnapshot,
    pub engine_tx: Option<UnboundedSender<EngineCommand>>,

    // Read-only OBS URL helper edit (for copy/select)
    pub obs_url_edit: TextEdit,

    // Editable Config fields
    pub bind_addr_edit: TextEdit,
    pub port_edit: TextEdit,
    pub app_name_edit: TextEdit,
    pub local_key_edit: TextEdit,
    pub auto_start: bool,

    pub kick_enabled: bool,
    pub kick_url_edit: TextEdit,
    pub kick_key_edit: TextEdit,

    pub yt_enabled: bool,
    pub yt_url_edit: TextEdit,
    pub yt_key_edit: TextEdit,

    // Setup-tab drafts for the Enabled switches. Kept apart from the live
    // `kick_enabled` / `yt_enabled` state so a snapshot never wipes an unsaved
    // toggle when the user switches tabs.
    pub kick_enabled_draft: bool,
    pub yt_enabled_draft: bool,

    pub queue_cap_edit: TextEdit,
    pub socket_buf_edit: TextEdit,
    pub reconnect_ms_edit: TextEdit,

    // Visibility toggles & feedback
    pub reveal_local_key: bool,
    pub reveal_kick_key: bool,
    pub reveal_yt_key: bool,
    pub status_banner: Option<(bool, String)>,

    // Collapsible sections
    pub obs_setup_open: bool,
    pub advanced_open: bool,
    pub kick_open: bool,
    pub youtube_open: bool,

    // macOS traffic lights: which button the pointer is over (None = plain dots)
    pub window_btn_hover: Option<WindowButton>,

    // Field validation messages
    pub err_port: Option<String>,
    pub err_kick_url: Option<String>,
    pub err_yt_url: Option<String>,
}

impl Default for UiState {
    fn default() -> Self {
        Self::new(AppConfig::default(), None)
    }
}

impl UiState {
    pub fn new(config: AppConfig, engine_tx: Option<UnboundedSender<EngineCommand>>) -> Self {
        let obs_url = config.obs_server_url();
        let snapshot = RelaySnapshot::from_config(&config);
        Self {
            tab: Tab::Dashboard,
            log_filter: LogFilter::All,
            obs_url_edit: TextEdit::new(&obs_url),
            bind_addr_edit: TextEdit::new(&config.ingest.bind_addr),
            port_edit: TextEdit::new(config.ingest.port.to_string()),
            app_name_edit: TextEdit::new(&config.ingest.app_name),
            local_key_edit: TextEdit::new(&config.ingest.stream_key),
            auto_start: config.ingest.auto_start,
            kick_enabled: config.kick.enabled,
            kick_url_edit: TextEdit::new(&config.kick.server_url),
            kick_key_edit: TextEdit::new(&config.kick.stream_key),
            yt_enabled: config.youtube.enabled,
            yt_url_edit: TextEdit::new(&config.youtube.server_url),
            yt_key_edit: TextEdit::new(&config.youtube.stream_key),
            kick_enabled_draft: config.kick.enabled,
            yt_enabled_draft: config.youtube.enabled,
            queue_cap_edit: TextEdit::new(config.perf.queue_capacity.to_string()),
            socket_buf_edit: TextEdit::new(config.perf.socket_buffer_kb.to_string()),
            reconnect_ms_edit: TextEdit::new(config.perf.reconnect_delay_ms.to_string()),
            reveal_local_key: false,
            reveal_kick_key: false,
            reveal_yt_key: false,
            status_banner: None,
            // The single OBS Connection section (setup steps + URL/key fields) starts
            // open while idle — that is the action the user needs — and folds itself
            // away automatically while a stream is live.
            obs_setup_open: true,
            advanced_open: false,
            kick_open: true,
            youtube_open: true,
            window_btn_hover: None,
            err_port: None,
            err_kick_url: None,
            err_yt_url: None,
            config,
            snapshot,
            engine_tx,
        }
    }

    pub fn apply_snapshot(&mut self, snap: RelaySnapshot) {
        if self.tab != Tab::Config {
            self.kick_enabled = snap.kick.enabled;
            self.yt_enabled = snap.youtube.enabled;
        }
        // The merged OBS Connection section folds away while live (to give the
        // metrics room) and reopens when the stream ends.
        let was_live = matches!(self.snapshot.ingest.status, IngestStatus::Live { .. });
        let is_live = matches!(snap.ingest.status, IngestStatus::Live { .. });
        if is_live != was_live {
            self.obs_setup_open = !is_live;
        }
        self.snapshot = snap;
    }

    pub fn sync_form_from_config(&mut self) {
        self.obs_url_edit = TextEdit::new(self.config.obs_server_url());
        self.bind_addr_edit = TextEdit::new(&self.config.ingest.bind_addr);
        self.port_edit = TextEdit::new(self.config.ingest.port.to_string());
        self.app_name_edit = TextEdit::new(&self.config.ingest.app_name);
        self.local_key_edit = TextEdit::new(&self.config.ingest.stream_key);
        self.auto_start = self.config.ingest.auto_start;
        self.kick_enabled = self.config.kick.enabled;
        self.kick_url_edit = TextEdit::new(&self.config.kick.server_url);
        self.kick_key_edit = TextEdit::new(&self.config.kick.stream_key);
        self.yt_enabled = self.config.youtube.enabled;
        self.yt_url_edit = TextEdit::new(&self.config.youtube.server_url);
        self.yt_key_edit = TextEdit::new(&self.config.youtube.stream_key);
        self.kick_enabled_draft = self.config.kick.enabled;
        self.yt_enabled_draft = self.config.youtube.enabled;
        self.queue_cap_edit = TextEdit::new(self.config.perf.queue_capacity.to_string());
        self.socket_buf_edit = TextEdit::new(self.config.perf.socket_buffer_kb.to_string());
        self.reconnect_ms_edit = TextEdit::new(self.config.perf.reconnect_delay_ms.to_string());
        self.err_port = None;
        self.err_kick_url = None;
        self.err_yt_url = None;
    }

    pub fn regenerate_local_key(&mut self) {
        let key = generate_stream_key();
        self.config.ingest.stream_key = key.clone();
        self.local_key_edit = TextEdit::new(&key);
        if let Some(tx) = &self.engine_tx {
            match self.config.save() {
                Ok(_) => {
                    let _ = tx.send(EngineCommand::UpdateConfig(Box::new(self.config.clone())));
                    self.status_banner =
                        Some((true, "Generated new local OBS stream key".to_owned()));
                }
                Err(e) => {
                    self.status_banner = Some((false, e));
                }
            }
        } else {
            self.status_banner = Some((true, "Generated new local OBS stream key".to_owned()));
        }
    }

    pub fn toggle_ingest_server(&mut self) {
        let running = !matches!(
            self.snapshot.ingest.status,
            IngestStatus::Stopped | IngestStatus::Error(_)
        );
        if let Some(tx) = &self.engine_tx {
            let cmd = if running {
                EngineCommand::StopIngest
            } else {
                EngineCommand::StartIngest
            };
            let _ = tx.send(cmd);
        } else {
            // Headless preview fallback
            self.snapshot.ingest.status = if running {
                IngestStatus::Stopped
            } else {
                IngestStatus::Listening
            };
        }
    }

    pub fn toggle_target(&mut self, id: TargetId) {
        let next = match id {
            TargetId::Kick => {
                let previous = self.kick_enabled;
                self.kick_enabled = !previous;
                self.config.kick.enabled = self.kick_enabled;
                // Keep a clean Setup draft in sync; a pending unsaved draft stays untouched.
                if self.kick_enabled_draft == previous {
                    self.kick_enabled_draft = self.kick_enabled;
                }
                self.kick_enabled
            }
            TargetId::YouTube => {
                let previous = self.yt_enabled;
                self.yt_enabled = !previous;
                self.config.youtube.enabled = self.yt_enabled;
                if self.yt_enabled_draft == previous {
                    self.yt_enabled_draft = self.yt_enabled;
                }
                self.yt_enabled
            }
        };
        if let Some(tx) = &self.engine_tx {
            let _ = tx.send(EngineCommand::ToggleTarget { id, enabled: next });
        } else {
            let target = match id {
                TargetId::Kick => &mut self.snapshot.kick,
                TargetId::YouTube => &mut self.snapshot.youtube,
            };
            target.enabled = next;
            target.status = if next {
                TargetStatus::Standby
            } else {
                TargetStatus::Disabled
            };
        }
    }

    pub fn save_and_apply_config(&mut self) {
        self.err_port = None;
        self.err_kick_url = None;
        self.err_yt_url = None;

        let port: u16 = match self.port_edit.text.trim().parse::<u16>() {
            Ok(p) if p >= 1024 => p,
            Ok(_) => {
                self.err_port = Some("Use a port >= 1024 (default 1935)".to_owned());
                return;
            }
            Err(_) => {
                self.err_port = Some("Enter a valid TCP port (e.g. 1935)".to_owned());
                return;
            }
        };

        let kick_url = self.kick_url_edit.text.trim().to_owned();
        if !kick_url.is_empty()
            && let Err(e) = ParsedRtmpUrl::parse(&kick_url)
        {
            self.err_kick_url = Some(e);
            return;
        }

        let yt_url = self.yt_url_edit.text.trim().to_owned();
        if !yt_url.is_empty()
            && let Err(e) = ParsedRtmpUrl::parse(&yt_url)
        {
            self.err_yt_url = Some(e);
            return;
        }

        let bind_addr = {
            let raw = self.bind_addr_edit.text.trim();
            if raw.is_empty() {
                "127.0.0.1".to_owned()
            } else {
                raw.to_owned()
            }
        };
        let app_name = {
            let raw = self.app_name_edit.text.trim().trim_matches('/');
            if raw.is_empty() {
                "live".to_owned()
            } else {
                raw.to_owned()
            }
        };
        let local_key = {
            let raw = self.local_key_edit.text.trim();
            if raw.is_empty() {
                generate_stream_key()
            } else {
                raw.to_owned()
            }
        };

        let queue_capacity = self
            .queue_cap_edit
            .text
            .trim()
            .parse::<usize>()
            .unwrap_or(512)
            .clamp(64, 8192);
        let socket_buffer_kb = self
            .socket_buf_edit
            .text
            .trim()
            .parse::<usize>()
            .unwrap_or(1024)
            .clamp(64, 16384);
        let reconnect_delay_ms = self
            .reconnect_ms_edit
            .text
            .trim()
            .parse::<u64>()
            .unwrap_or(1000)
            .clamp(250, 30_000);

        self.config.ingest.bind_addr = bind_addr;
        self.config.ingest.port = port;
        self.config.ingest.app_name = app_name;
        self.config.ingest.stream_key = local_key;
        self.config.ingest.auto_start = self.auto_start;

        self.config.kick.enabled = self.kick_enabled_draft;
        self.config.kick.server_url = kick_url;
        self.config.kick.stream_key = self.kick_key_edit.text.trim().to_owned();

        self.config.youtube.enabled = self.yt_enabled_draft;
        self.config.youtube.server_url = yt_url;
        self.config.youtube.stream_key = self.yt_key_edit.text.trim().to_owned();

        // Keep the live toggle mirrors in sync with what was just saved.
        self.kick_enabled = self.kick_enabled_draft;
        self.yt_enabled = self.yt_enabled_draft;

        self.config.perf.queue_capacity = queue_capacity;
        self.config.perf.socket_buffer_kb = socket_buffer_kb;
        self.config.perf.reconnect_delay_ms = reconnect_delay_ms;

        self.obs_url_edit = TextEdit::new(self.config.obs_server_url());
        self.local_key_edit = TextEdit::new(&self.config.ingest.stream_key);

        if let Some(tx) = &self.engine_tx {
            match self.config.save() {
                Ok(_) => {
                    let _ = tx.send(EngineCommand::UpdateConfig(Box::new(self.config.clone())));
                    self.status_banner = Some((true, "Configuration saved and applied".to_owned()));
                }
                Err(e) => {
                    self.status_banner = Some((false, e));
                }
            }
        } else {
            self.status_banner = Some((true, "Configuration applied".to_owned()));
        }
    }

    /// Populates realistic streaming metrics for `--scene live` headless snapshots.
    pub fn apply_live_preview_scene(&mut self) {
        self.config.kick.stream_key = "sk_us-west-2_preview_demo_key".to_owned();
        self.config.youtube.stream_key = "abcd-efgh-ijkl-mnop-qrst".to_owned();
        self.sync_form_from_config();
        // Live preview matches what `apply_snapshot` does on a LIVE transition:
        // the connection details fold away to leave room for the metrics.
        self.obs_setup_open = false;
        self.snapshot = RelaySnapshot {
            ingest: IngestTelemetry {
                status: IngestStatus::Live {
                    peer: "127.0.0.1:54128".to_owned(),
                },
                bitrate_kbps: 6_240.5,
                total_bytes: 1_428_000_000,
                video_frames: 108_420,
                audio_frames: 84_600,
                uptime_secs: 1842,
                stream_summary: Some("1920x1080 @ 60 fps · 6000 kbps · 48 kHz".to_owned()),
            },
            kick: TargetTelemetry {
                id: TargetId::Kick,
                enabled: true,
                configured: true,
                status: TargetStatus::Live,
                bitrate_kbps: 6_238.2,
                total_bytes: 1_427_400_000,
                frames_sent: 193_020,
                dropped_frames: 0,
                reconnects: 0,
                uptime_secs: 1841,
                last_error: None,
            },
            youtube: TargetTelemetry {
                id: TargetId::YouTube,
                enabled: true,
                configured: true,
                status: TargetStatus::Live,
                bitrate_kbps: 6_239.0,
                total_bytes: 1_427_650_000,
                frames_sent: 193_020,
                dropped_frames: 0,
                reconnects: 0,
                uptime_secs: 1841,
                last_error: None,
            },
            logs: sample_logs(),
        };
    }

    pub fn apply_logs_preview_scene(&mut self) {
        self.apply_live_preview_scene();
        self.tab = Tab::Logs;
    }
}

fn sample_logs() -> Vec<LogEntry> {
    vec![
        LogEntry {
            seq: 1,
            timestamp: "19:40:01".to_owned(),
            level: LogLevel::Info,
            source: "Ingest".to_owned(),
            message: "Listening for OBS on rtmp://127.0.0.1:1935".to_owned(),
        },
        LogEntry {
            seq: 2,
            timestamp: "19:41:12".to_owned(),
            level: LogLevel::Info,
            source: "Ingest".to_owned(),
            message: "OBS stream LIVE from 127.0.0.1:54128".to_owned(),
        },
        LogEntry {
            seq: 3,
            timestamp: "19:41:12".to_owned(),
            level: LogLevel::Info,
            source: "Ingest".to_owned(),
            message: "Stream metadata: 1920x1080 @ 60 fps · 6000 kbps · 48 kHz".to_owned(),
        },
        LogEntry {
            seq: 4,
            timestamp: "19:41:12".to_owned(),
            level: LogLevel::Warn,
            source: "YouTube".to_owned(),
            message: "Connection reset by peer; retrying in 1.0s (attempt #1)".to_owned(),
        },
        LogEntry {
            seq: 5,
            timestamp: "19:41:13".to_owned(),
            level: LogLevel::Info,
            source: "Kick".to_owned(),
            message: "LIVE on rtmps://fa723fc1b171.global-contribute.live-video.net/app".to_owned(),
        },
        LogEntry {
            seq: 6,
            timestamp: "19:41:14".to_owned(),
            level: LogLevel::Info,
            source: "YouTube".to_owned(),
            message: "LIVE on rtmp://a.rtmp.youtube.com/live2".to_owned(),
        },
    ]
}

/// The neutral kit is a cold, dim blue-gray scheme (hue 265, low chroma) that reads flat on
/// the dashboard. Re-hue everything toward warm amber, lift the lightness of the ink ramp and
/// the surfaces, and push the accent/state colours brighter and more saturated so the whole
/// palette feels alive.
fn themed_kit(dark: bool) -> Kit {
    let mut k = Kit::neutral(dark);
    let vivid = |h: f32, l_dark: f32, l_light: f32, chroma: f32| {
        if dark {
            oklch(l_dark, chroma, h)
        } else {
            oklch(l_light, chroma, h)
        }
    };

    // Ink ramp: warm grays, clearly lifted in the dark so labels stop sinking into cards.
    k.c.text_base = vivid(75.0, 0.965, 0.22, 0.006);
    k.c.text_muted = vivid(75.0, 0.83, 0.44, 0.02);
    k.c.text_faint = vivid(75.0, 0.71, 0.55, 0.016);
    k.c.icon_muted = k.c.text_muted;
    k.c.icon_faint = k.c.text_faint;

    if dark {
        // Surfaces one step lighter with the same warm cast: page, cards, deep wells.
        k.c.page = oklch(0.195, 0.006, 70.0);
        k.c.bg_base = oklch(0.255, 0.008, 70.0);
        k.c.bg_deep = oklch(0.165, 0.005, 70.0);
        k.c.layer_02 = oklch(0.205, 0.006, 70.0);
        // Segmented tracks and fields sit as translucent dark glass on the canvas.
        k.c.layer_01 = oklch(0.16, 0.006, 70.0).alpha(0.55);
        k.c.surface_raised = k.c.bg_base;
        k.c.surface_raised_base = k.c.bg_base;
    }

    // Accent: a brighter, more saturated blue for dots, toggles and links.
    let accent = oklch(if dark { 0.72 } else { 0.60 }, 0.19, 250.0);
    k.c.bg_accent = accent;
    k.c.text_accent = if dark {
        accent
    } else {
        oklch(0.52, 0.19, 250.0)
    };
    k.c.border_focus = accent;
    k.c.border_active = accent;

    // State colours: lift the fg/icon lightness and chroma so LIVE/KEY/error text pops,
    // and make the pill backgrounds a touch more chromatic.
    for (colors, h) in [
        (&mut k.c.success, 150.0),
        (&mut k.c.warning, 85.0),
        (&mut k.c.danger, 25.0),
        (&mut k.c.info, 256.0),
    ] {
        colors.fg = vivid(h, 0.82, 0.50, 0.17);
        colors.icon = colors.fg;
        colors.bg = if dark {
            oklcha(0.33, 0.055, h, 1.0)
        } else {
            oklcha(0.95, 0.05, h, 1.0)
        };
    }
    // Amber reads darker than green/red at the same lightness — hue it to a true warm orange
    // and push it bright so "KEY NEEDED" badges and setup hints hold their own next to greens.
    if dark {
        k.c.warning.fg = oklch(0.87, 0.155, 60.0);
        k.c.warning.icon = k.c.warning.fg;
        k.c.warning.bg = oklcha(0.37, 0.065, 60.0, 1.0);
        k.c.warning.border = oklch(0.50, 0.10, 60.0);
    }
    k
}

pub fn view(s: &UiState, cx: &mut Cx<UiState>) -> El {
    let k = themed_kit(cx.system_dark());
    // Liquid Glass: when the OS Acrylic backdrop is live the root goes translucent so
    // the material shows through; otherwise the opaque theme page (headless, old
    // Windows, reduced transparency) looks exactly as before.
    let backdrop_live = cx.window_backdrop().is_active();
    GLASS.with(|g| g.set(backdrop_live));
    let overlays = Vec::new();

    let banner = s.status_banner.as_ref().map(|(ok, msg)| {
        let variant = if *ok {
            CalloutVariant::Success
        } else {
            CalloutVariant::Danger
        };
        col().w_full().px(16.0).pt(12.0).child(
            Callout::new()
                .variant(variant)
                .description(msg.as_str())
                .on_close(|s: &mut UiState| s.status_banner = None)
                .build(&k)
                .key("status-banner"),
        )
    });

    let page = col()
        .key("main")
        .w_full()
        .grow(1.0)
        .min_h(0.0)
        .children(banner);

    let page = match s.tab {
        Tab::Dashboard => page.child(scrolling_page(dashboard_view(s, &k), &k)),
        Tab::Config => page
            .child(scrolling_page(config_view(s, &k), &k))
            .child(config_actions(s, &k)),
        Tab::Logs => page.px(16.0).py(14.0).child(logs_view(s, &k)),
    };

    let body = col().key("root").w_full().h_full();
    // Glass canvas: a deep vertical wash with soft coloured light blooms behind the
    // cards. Under the live OS Acrylic backdrop the base goes translucent so the
    // desktop material still shows through the blooms.
    let body = if backdrop_live {
        body.fill(k.c.page.alpha(0.55))
    } else if k.dark {
        body.fill(k.c.page)
            .gradient(oklch(0.205, 0.012, 275.0), oklch(0.135, 0.010, 265.0))
    } else {
        body.fill(k.c.page)
    };
    let body = body
        .children(ambient_glows(&k, backdrop_live))
        .child(header_bar(s, &k, cx))
        .child(Divider::horizontal().build(&k))
        .child(page);

    rune_kit::root(body, overlays)
}

/// Soft coloured light blooms painted behind the content so the frosted cards have
/// something to refract. Absolutely pinned to the window corners, so they stretch
/// with any window size and never take part in layout.
fn ambient_glows(k: &Kit, backdrop_live: bool) -> Vec<El> {
    if !k.dark {
        return Vec::new();
    }
    let dim = if backdrop_live { 0.7 } else { 1.0 };
    let glow = |left: Option<f32>,
                top: Option<f32>,
                right: Option<f32>,
                bottom: Option<f32>,
                size: f32,
                color: Color,
                strength: f32| {
        el().pin(left, top, right, bottom)
            .size(size, size)
            .radial_gradient(
                [0.5, 0.5],
                size * 0.5,
                [
                    (0.0, color.alpha(strength * dim)),
                    (0.5, color.alpha(strength * 0.55 * dim)),
                    (1.0, Color::TRANSPARENT),
                ],
            )
    };
    vec![
        // Indigo bloom, top-left.
        glow(
            Some(-130.0),
            Some(-110.0),
            None,
            None,
            380.0,
            oklch(0.62, 0.22, 292.0),
            0.50,
        ),
        // App-accent blue, top-right.
        glow(
            None,
            Some(-90.0),
            Some(-130.0),
            None,
            360.0,
            oklch(0.68, 0.19, 245.0),
            0.44,
        ),
        // Teal bloom, bottom-left.
        glow(
            Some(-140.0),
            None,
            None,
            Some(-40.0),
            380.0,
            oklch(0.68, 0.15, 180.0),
            0.34,
        ),
        // Warm amber ember, bottom-right.
        glow(
            None,
            None,
            Some(-100.0),
            Some(-100.0),
            320.0,
            oklch(0.74, 0.16, 55.0),
            0.20,
        ),
    ]
}

/// A page's content inside the viewport that scrolls it, with native macOS scrollbar behaviour.
fn scrolling_page(content: El, k: &Kit) -> El {
    k.scroll_bar(
        col()
            .key("main-scroll")
            .w_full()
            .grow(1.0)
            .min_h(0.0)
            .scroll(ScrollSpec::default())
            .padding(16.0)
            .gap(12.0)
            .child(content),
    )
}

fn header_bar(s: &UiState, k: &Kit, cx: &Cx<UiState>) -> El {
    let (badge_label, dot_color, subtitle, subtitle_color) = match &s.snapshot.ingest.status {
        IngestStatus::Live { .. } => (
            "LIVE",
            k.c.success.fg,
            format!("Live · {}", format_duration(s.snapshot.ingest.uptime_secs)),
            k.c.success.fg,
        ),
        IngestStatus::Listening => (
            "READY",
            k.c.bg_accent,
            format!("Listening · port {}", s.config.ingest.port),
            k.c.text_muted,
        ),
        IngestStatus::Stopped => (
            "STOPPED",
            k.c.text_faint,
            format!("Stopped · port {}", s.config.ingest.port),
            k.c.text_faint,
        ),
        IngestStatus::Error(_) => (
            "ERROR",
            k.c.danger.fg,
            "Ingest error".to_owned(),
            k.c.danger.fg,
        ),
    };

    let title_stack = col()
        .center()
        .min_w(0.0)
        .gap(1.0)
        .child(
            text("Relaybit")
                .font(k.ty.ui_medium)
                .color(k.c.text_base)
                .truncate(),
        )
        .child(
            text(subtitle)
                .font(TextStyle {
                    size: 11.0,
                    weight: 500.0,
                    line_height: 13.0,
                    ..k.ty.small_medium
                })
                .color(subtitle_color)
                .truncate(),
        );

    let status_badge = status_pill(k, badge_label, dot_color).key("ingest-badge");

    // The header rail is a frosted glass bar: a thin translucent tint over the
    // blurred canvas, brighter rim under the live OS backdrop.
    let header_fill = glass_bar_fill(k);
    let titlebar = WindowTitlebar::from_insets(cx.chrome_insets())
        .key("titlebar")
        .height(48.0)
        .fill(header_fill)
        .leading(traffic_lights(s, k))
        .center(title_stack)
        .trailing(status_badge)
        .build(k);

    let err_count = s
        .snapshot
        .logs
        .iter()
        .filter(|e| e.level == LogLevel::Error)
        .count();

    let mut nav = SegmentedControl::new(&["Live", "Setup", "Logs"], Some(s.tab.index()))
        .label("Navigation")
        .as_tabs()
        .width(None)
        .on_pick(|s: &mut UiState, idx, _| {
            s.tab = Tab::from_index(idx);
            s.status_banner = None;
        });

    if err_count > 0 {
        nav = nav.trailing(
            2,
            Badge::new(err_count.to_string())
                .variant(BadgeVariant::Danger)
                .mono()
                .build(k),
        );
    }

    let header = col()
        .key("header")
        .w_full()
        .fill(glass_bar_fill(k))
        .child(titlebar)
        .child(
            col()
                .w_full()
                .px(16.0)
                .pt(2.0)
                .pb(10.0)
                .child(raised_tabs(nav.build(k), k).key("nav-tabs")),
        );
    if k.dark {
        header.backdrop_blur(18.0)
    } else {
        header
    }
}

/// The header's tab switcher as the one raised, physical control on the page: a soft drop
/// shadow lifts it, and an inset top shadow sinks the groove the segments sit in.
fn raised_tabs(tabs: El, k: &Kit) -> El {
    let a = if k.dark { 0.45 } else { 0.18 };
    tabs.box_shadow(rune::Shadow {
        y: 1.5,
        blur: 3.0,
        color: rune::Color::BLACK.alpha(a * 0.55),
        ..Default::default()
    })
    .box_shadow(rune::Shadow {
        y: -1.0,
        blur: 1.5,
        spread: 0.5,
        color: rune::Color::BLACK.alpha(a * 0.4),
        inset: true,
        ..Default::default()
    })
}

/// macOS traffic lights: close, minimize and zoom dots that act as the window's caption
/// controls. Each dot shows its glyph only while the pointer is over it, as on macOS.
fn traffic_lights(s: &UiState, k: &Kit) -> El {
    let glyph = k.c.text_faint;
    let (close, minimize, zoom) = (
        hex("#ff5f57").unwrap_or(k.c.danger.fg),  // macOS systemRed
        hex("#febc2e").unwrap_or(k.c.warning.fg), // macOS systemYellow
        hex("#28c840").unwrap_or(k.c.success.fg), // macOS systemGreen
    );

    let light = |key: &'static str, btn: WindowButton, base: Color| {
        let hovered = s.window_btn_hover == Some(btn);
        let mut dot = el()
            .key(format!("traffic-{key}"))
            .size(12.0, 12.0)
            .radius(6.0)
            .center_y()
            .fill(if hovered { base } else { base.alpha(0.55) })
            .hover(base.alpha(0.85))
            .press(base.alpha(0.65))
            .on_hover_change(move |s: &mut UiState, inside: bool, _| {
                s.window_btn_hover = inside.then_some(btn);
            });
        if hovered {
            dot = dot.center().child(
                text(match btn {
                    WindowButton::Close => "×",
                    WindowButton::Minimize => "–",
                    WindowButton::Zoom => "+",
                })
                .font(TextStyle {
                    size: 9.0,
                    weight: 700.0,
                    line_height: 9.0,
                    ..k.ty.small_medium
                })
                .color(glyph),
            );
        }
        dot
    };

    let press = |btn: WindowButton| {
        move |_: &mut UiState, tx: &mut Tx| match btn {
            WindowButton::Close => tx.close_window(),
            WindowButton::Minimize => tx.minimize(),
            WindowButton::Zoom => tx.toggle_maximized(),
        }
    };

    let light_press = |key: &'static str, btn: WindowButton, base: Color| {
        light(key, btn, base).on_press_tx(press(btn))
    };

    row()
        .key("traffic-lights")
        .gap(8.0)
        .center_y()
        .child(light_press("close", WindowButton::Close, close))
        .child(light_press("minimize", WindowButton::Minimize, minimize))
        .child(light_press("zoom", WindowButton::Zoom, zoom))
}

/// The header's status pill: tinted with the state colour, a glowing dot and a tracked
/// mono label. On glass it thins out so the backdrop bleeds through the capsule.
fn status_pill(k: &Kit, label: &str, state: Color) -> El {
    let glow = if k.dark { 0.45 } else { 0.35 };
    let glass = glass_enabled();
    row()
        .role("status")
        .label(label.to_owned())
        .center_y()
        .gap(5.0)
        .h(20.0)
        .px(9.0)
        .radius(k.radius.xl)
        .fill(state.alpha(if glass {
            0.10
        } else if k.dark {
            0.16
        } else {
            0.12
        }))
        .border(
            0.5,
            if glass {
                k.c.white.alpha(0.22)
            } else {
                state.alpha(0.55)
            },
        )
        .child(
            el().size(6.0, 6.0)
                .radius(3.0)
                .fill(state)
                .shadow(0.0, 2.0, state.alpha(glow)),
        )
        .child(
            text(label)
                .font(TextStyle {
                    size: 10.0,
                    weight: 700.0,
                    line_height: 11.0,
                    tracking: 0.6,
                    ..k.ty.mono
                })
                .color(if k.dark {
                    state
                } else {
                    state.mix(k.c.text_base, 0.45)
                }),
        )
}

/// Primary live status card: ingest state, start/stop control, and compact 3-metric strip.
fn ingest_hero_card(s: &UiState, k: &Kit) -> El {
    let ingest_running = !matches!(
        s.snapshot.ingest.status,
        IngestStatus::Stopped | IngestStatus::Error(_)
    );
    let is_live = matches!(s.snapshot.ingest.status, IngestStatus::Live { .. });

    let (headline, subtitle, dot_color) = match &s.snapshot.ingest.status {
        IngestStatus::Live { peer } => (
            "Streaming Live",
            s.snapshot
                .ingest
                .stream_summary
                .clone()
                .unwrap_or_else(|| format!("OBS connected ({peer})")),
            k.c.success.fg,
        ),
        IngestStatus::Listening => (
            "Waiting for OBS",
            "Point OBS at the server URL below".to_owned(),
            k.c.bg_accent,
        ),
        IngestStatus::Stopped => (
            "Ingest Stopped",
            "Start server to accept OBS".to_owned(),
            k.c.text_faint,
        ),
        IngestStatus::Error(_) => (
            "Ingest Error",
            "Unable to bind local RTMP port".to_owned(),
            k.c.danger.fg,
        ),
    };

    let server_btn = Button::new(if ingest_running { "Stop" } else { "Start" })
        .control_size(ControlSize::Regular)
        .variant(if ingest_running {
            ButtonVariant::Danger
        } else {
            ButtonVariant::Contrast
        })
        .on_press(|s: &mut UiState| s.toggle_ingest_server())
        .build(k)
        .key("toggle-server-btn");

    let uptime_val = if is_live {
        format_duration(s.snapshot.ingest.uptime_secs)
    } else {
        "—".to_owned()
    };
    let data_val = if s.snapshot.ingest.total_bytes > 0 {
        format_bytes(s.snapshot.ingest.total_bytes)
    } else {
        "—".to_owned()
    };

    // The console readout: bitrate is the hero number; the meter bar under it is
    // a signal-strength style fill toward a 8 Mbps reference ceiling. Before the
    // first frame the readout steps aside for guidance instead of showing dashes.
    let meter_fill = if is_live {
        (s.snapshot.ingest.bitrate_kbps / 8_000.0).clamp(0.04, 1.0) as f32
    } else {
        0.0
    };
    let metrics_strip = if is_live {
        Some(
            col()
                .w_full()
                .px(12.0)
                .py(10.0)
                .gap(8.0)
                .radius(k.radius.md)
                .fill(inset_fill(k))
                .border(0.5, glass_rim(k, GlassRole::Quiet))
                .child(
                    row()
                        .w_full()
                        .justify_between()
                        .gap(10.0)
                        .center_y()
                        .child(
                            col()
                                .gap(2.0)
                                .child(eyebrow("STREAM BITRATE", k.c.text_faint, k))
                                .child(
                                    text(format_bitrate(s.snapshot.ingest.bitrate_kbps))
                                        .font(TextStyle {
                                            size: 26.0,
                                            weight: 600.0,
                                            line_height: 30.0,
                                            tracking: -0.3,
                                            ..k.ty.mono
                                        })
                                        .color(k.c.text_base)
                                        .shrink(),
                                ),
                        )
                        .child(
                            col()
                                .items_end()
                                .gap(2.0)
                                .child(eyebrow("UPTIME  ·  SENT", k.c.text_faint, k))
                                .child(
                                    text(format!("{}  ·  {}", uptime_val, data_val))
                                        .font(k.ty.mono)
                                        .color(k.c.text_muted)
                                        .truncate()
                                        .shrink()
                                        .min_w(0.0),
                                ),
                        ),
                )
                .child(signal_meter(k, dot_color, meter_fill, is_live)),
        )
    } else {
        None
    };

    // A soft state-coloured glow in the top-right corner: green while live, blue
    // when ready for OBS, red on an ingest error. Stopped stays neutral.
    let glow = match &s.snapshot.ingest.status {
        IngestStatus::Stopped => None,
        _ => Some(dot_color),
    };
    let mut card = surface_card(k);
    if let Some(glow) = glow {
        card = card.radial_gradient(
            [0.92, -0.05],
            240.0,
            [(0.0, glow.alpha(0.22)), (1.0, Color::TRANSPARENT)],
        );
    }
    let mut card = card
        .key("ingest-hero-card")
        .gap(12.0)
        .child(
            row()
                .w_full()
                .justify_between()
                .center_y()
                .gap(10.0)
                .child(
                    col()
                        .grow(1.0)
                        .shrink()
                        .min_w(0.0)
                        .gap(3.0)
                        .child(
                            row()
                                .gap(7.0)
                                .center_y()
                                .child(el().size(8.0, 8.0).radius(4.0).fill(dot_color))
                                .child(
                                    text(headline)
                                        .font(TextStyle {
                                            size: 17.0,
                                            weight: 600.0,
                                            line_height: 22.0,
                                            tracking: -0.2,
                                            ..k.ty.ui
                                        })
                                        .color(k.c.text_base),
                                ),
                        )
                        .child(
                            text(subtitle)
                                .font(k.ty.caption())
                                .color(k.c.text_muted)
                                .truncate()
                                .w_full(),
                        ),
                )
                .child(server_btn),
        )
        .children(metrics_strip)
        .child(Divider::horizontal().build(k))
        .child(obs_connection_section(s, k));

    if let IngestStatus::Error(err) = &s.snapshot.ingest.status {
        card = card.child(
            Callout::danger()
                .title("Ingest server error")
                .description(err.as_str())
                .build(k),
        );
    }

    card
}

/// Segmented signal meter: 24 fixed cells, the lit portion in the state colour with a
/// gentle brightness ramp so the bar reads as a level, not a block. Unlit cells stay
/// barely visible so the bar reads even at rest.
fn signal_meter(k: &Kit, state: Color, fill: f32, live: bool) -> El {
    const CELLS: usize = 24;
    let lit = if live {
        ((fill * CELLS as f32).round() as usize).clamp(1, CELLS)
    } else {
        0
    };
    row()
        .w_full()
        .gap(3.0)
        .h(6.0)
        .children((0..CELLS).map(|cell| {
            // Ramp from 0.72 brightness at the first lit cell to 1.0 at the last,
            // so the edge of the fill is the brightest point of the bar.
            let ramp = if cell < lit {
                0.72 + 0.28 * ((cell + 1) as f32 / lit.max(1) as f32)
            } else {
                0.0
            };
            el().grow(1.0)
                .h_full()
                .radius(k.radius.xs)
                .fill(if cell < lit {
                    state.alpha(ramp)
                } else {
                    k.c.text_faint.alpha(0.15)
                })
        }))
}

/// Small tracked uppercase caption used for section labels and stat headers.
fn eyebrow(label: &str, color: Color, k: &Kit) -> El {
    text(label)
        .font(TextStyle {
            size: 10.0,
            weight: 700.0,
            line_height: 12.0,
            tracking: 0.7,
            ..k.ty.small_medium
        })
        .color(color)
}

/// Fill for an inset well nested inside a card: a translucent dark pane so the
/// frosted card underneath still reads through, keeping the layer light on light.
fn inset_fill(k: &Kit) -> Color {
    if !k.dark {
        return k.c.layer_02;
    }
    Color::BLACK.alpha(if glass_enabled() { 0.15 } else { 0.22 })
}

/// One stat cell: tracked caption over a monospace value in the given ink.
fn stat_cell(k: &Kit, label: &str, value: &str, color: Color) -> El {
    col()
        .grow(1.0)
        .shrink()
        .min_w(0.0)
        .gap(3.0)
        .child(eyebrow(label, k.c.text_faint, k))
        .child(
            text(value)
                .font(TextStyle {
                    size: 13.0,
                    weight: 500.0,
                    line_height: 18.0,
                    ..k.ty.mono
                })
                .color(color)
                .truncate()
                .w_full(),
        )
}

fn metric_cell(k: &Kit, label: &str, value: &str, active: bool) -> El {
    stat_cell(
        k,
        label,
        value,
        if active {
            k.c.text_base
        } else {
            k.c.text_muted
        },
    )
}

/// The single OBS Connection section inside the hero card: setup steps, the copyable
/// Server URL, and the masked Stream Key with reveal/copy/New — all one fold, no
/// duplicated URL blocks. Open by default while idle, auto-folded while live.
fn obs_connection_section(s: &UiState, k: &Kit) -> El {
    let copy_url_for_action = s.config.obs_server_url();
    let url_field = Field::new()
        .label("Server URL")
        .control(
            TextInput::new(&s.obs_url_edit)
                .label("OBS Server URL")
                .read_only(true)
                .width(None)
                .text_style(k.ty.mono)
                .copy_button()
                .on_edit(|s: &mut UiState| &mut s.obs_url_edit)
                .on_action(move |s: &mut UiState, tx: &mut Tx| {
                    tx.copy(copy_url_for_action.clone());
                    s.status_banner = Some((true, "Copied OBS Server URL".to_owned()));
                })
                .build(k)
                .key("obs-url-input"),
        )
        .build(k);

    let copy_key_for_action = s.config.ingest.stream_key.clone();
    let key_field = Field::new()
        .label("Stream Key")
        .control(
            TextInput::new(&s.local_key_edit)
                .label("OBS Stream Key")
                .read_only(true)
                .secure()
                .revealed(s.reveal_local_key)
                .width(None)
                .text_style(k.ty.mono)
                .trailing(
                    row()
                        .gap(4.0)
                        .center_y()
                        .child(
                            IconButton::new(if s.reveal_local_key {
                                k.glyph.eye_off
                            } else {
                                k.glyph.eye
                            })
                            .control_size(ControlSize::Small)
                            .variant(IconButtonVariant::Ghost)
                            .label(if s.reveal_local_key {
                                "Hide key"
                            } else {
                                "Show key"
                            })
                            .help(if s.reveal_local_key {
                                "Hide stream key"
                            } else {
                                "Show stream key"
                            })
                            .on_press(|s: &mut UiState| s.reveal_local_key = !s.reveal_local_key)
                            .build(k)
                            .key("toggle-local-key"),
                        )
                        .child(
                            IconButton::new(k.glyph.copy)
                                .control_size(ControlSize::Small)
                                .variant(IconButtonVariant::Ghost)
                                .label("Copy stream key")
                                .help("Copy stream key")
                                .on_press_tx(move |s: &mut UiState, tx: &mut Tx| {
                                    tx.copy(copy_key_for_action.clone());
                                    s.status_banner =
                                        Some((true, "Copied OBS Stream Key".to_owned()));
                                })
                                .build(k)
                                .key("copy-local-key"),
                        )
                        .child(
                            Button::new("New")
                                .control_size(ControlSize::Small)
                                .variant(ButtonVariant::Ghost)
                                .help("Generate a new local stream key (update OBS after)")
                                .on_press(|s: &mut UiState| s.regenerate_local_key())
                                .build(k)
                                .key("regen-local-key"),
                        ),
                )
                .on_edit(|s: &mut UiState| &mut s.local_key_edit)
                .build(k)
                .key("obs-key-input"),
        )
        .build(k);

    let endpoint_hint = format!("{}:{}", s.config.ingest.bind_addr, s.config.ingest.port);
    let muted = k.c.text_muted;
    let mono = k.ty.mono;

    // Setup guidance lives in the same section as the fields, so the wizard and the
    // URL/key details read as one block. While the server is listening it is the
    // three-step OBS hand-off; otherwise a single line, since Start is the action.
    let panel_fill = inset_fill(k);
    let rim = if glass_enabled() {
        k.c.border_base
    } else {
        Color::TRANSPARENT
    };
    let guidance = if matches!(s.snapshot.ingest.status, IngestStatus::Listening) {
        let step = |num: &str, label: &str, k: &Kit| {
            row()
                .gap(10.0)
                .center_y()
                .child(
                    el().size(20.0, 20.0)
                        .radius(10.0)
                        .fill(k.c.bg_accent.alpha(0.85))
                        .center()
                        .child(
                            text(num)
                                .font(TextStyle {
                                    size: 11.0,
                                    weight: 700.0,
                                    line_height: 12.0,
                                    ..k.ty.mono
                                })
                                .color(k.c.text_inverse),
                        ),
                )
                .child(
                    text(label)
                        .font(k.ty.ui)
                        .color(k.c.text_base)
                        .grow(1.0)
                        .shrink()
                        .min_w(0.0)
                        .wrap(),
                )
        };
        col()
            .w_full()
            .padding(12.0)
            .gap(10.0)
            .radius(k.radius.lg)
            .fill(panel_fill)
            .border(0.5, rim)
            .child(
                text("Ready when you are")
                    .font(k.ty.body_medium)
                    .color(k.c.text_base),
            )
            .child(step("1", "Copy the server URL and key below", k))
            .child(step("2", "OBS → Settings → Stream → Service: Custom", k))
            .child(step("3", "Paste them in, then Start Streaming", k))
    } else {
        col()
            .w_full()
            .padding(12.0)
            .radius(k.radius.lg)
            .fill(panel_fill)
            .border(0.5, rim)
            .child(
                text("Press Start, then point OBS at this app.")
                    .font(k.ty.caption())
                    .color(k.c.text_muted)
                    .wrap()
                    .w_full(),
            )
    };

    let content = col()
        .w_full()
        .pt(6.0)
        .gap(10.0)
        .child(guidance)
        .child(url_field)
        .child(key_field);

    Collapsible::new("OBS Connection", s.obs_setup_open)
        .arrow_always()
        .arrow_end()
        .title_with(move |font, ink| {
            row()
                .shrink()
                .min_w(0.0)
                .gap(8.0)
                .center_y()
                .child(text("OBS Connection").font(font).color(ink))
                .child(
                    text(endpoint_hint)
                        .font(mono)
                        .color(muted)
                        .truncate()
                        .shrink()
                        .min_w(0.0),
                )
        })
        .on_toggle(|s: &mut UiState| s.obs_setup_open = !s.obs_setup_open)
        .child(content)
        .build(k)
        .key("obs-ingest-card")
}

fn dashboard_view(s: &UiState, k: &Kit) -> El {
    let enabled_count =
        usize::from(s.snapshot.kick.enabled) + usize::from(s.snapshot.youtube.enabled);
    let summary_label = match enabled_count {
        0 => "None active",
        1 => "1 active",
        _ => "2 active",
    };

    col()
        .key("dashboard-pane")
        .w_full()
        .gap(12.0)
        .child(ingest_hero_card(s, k))
        .child(
            row()
                .w_full()
                .pt(4.0)
                .justify_between()
                .center_y()
                .child(
                    row()
                        .gap(8.0)
                        .center_y()
                        .child(
                            text("Destinations")
                                .font(k.ty.body_medium)
                                .color(k.c.text_base),
                        )
                        .child(text(summary_label).font(k.ty.mono).color(ink_faint(k))),
                )
                .child(
                    Button::new("Configure")
                        .control_size(ControlSize::Small)
                        .variant(ButtonVariant::Ghost)
                        .on_press(|s: &mut UiState| {
                            s.tab = Tab::Config;
                            s.status_banner = None;
                        })
                        .build(k)
                        .key("goto-config-btn"),
                ),
        )
        .child(
            col()
                .key("targets-grid")
                .w_full()
                .gap(10.0)
                .child(destination_card(
                    k,
                    &s.snapshot.kick,
                    &s.config.kick.server_url,
                ))
                .child(destination_card(
                    k,
                    &s.snapshot.youtube,
                    &s.config.youtube.server_url,
                )),
        )
        .child(session_strip(s, k))
}

/// Bottom session strip: per-direction frame counts and the connected OBS peer,
/// so the dashboard reads as one complete session at a glance. Before the first
/// stream it stays a quiet hint instead of four zero counters.
fn session_strip(s: &UiState, k: &Kit) -> El {
    let ingest = &s.snapshot.ingest;
    let live = matches!(ingest.status, IngestStatus::Live { .. });
    let any_traffic = ingest.video_frames > 0
        || ingest.audio_frames > 0
        || s.snapshot.kick.frames_sent > 0
        || s.snapshot.youtube.frames_sent > 0;
    let peer = match &ingest.status {
        IngestStatus::Live { peer } => peer.as_str(),
        _ => "—",
    };

    let mut strip = surface_card_compact(k)
        .key("session-strip")
        .gap(10.0)
        .child(
            row()
                .w_full()
                .justify_between()
                .center_y()
                .child(
                    row()
                        .gap(6.0)
                        .center_y()
                        // The tally light: lit while OBS is sending, the console's
                        // single point of "is this thing on".
                        .child(
                            el().size(7.0, 7.0)
                                .radius(3.5)
                                .fill(if live {
                                    hex("#ff2e4d").unwrap_or(k.c.danger.fg)
                                } else {
                                    k.c.text_faint.alpha(0.25)
                                })
                                .shadow(
                                    0.0,
                                    3.0,
                                    if live {
                                        hex("#ff2e4d").unwrap_or(k.c.danger.fg).alpha(0.5)
                                    } else {
                                        Color::TRANSPARENT
                                    },
                                ),
                        )
                        .child(text("Session").font(k.ty.caption()).color(k.c.text_faint)),
                )
                .child(
                    text(peer)
                        .font(k.ty.mono)
                        .color(if live { k.c.text_muted } else { k.c.text_faint })
                        .truncate()
                        .shrink()
                        .min_w(0.0),
                ),
        );

    if !any_traffic && !live {
        strip = strip.child(
            text("No stream yet — the counters fill in once OBS starts sending.")
                .font(k.ty.caption())
                .color(k.c.text_faint),
        );
        return strip;
    }

    strip.child(
        row()
            .w_full()
            .px(12.0)
            .py(10.0)
            .gap(8.0)
            .radius(k.radius.md)
            .fill(inset_fill(k))
            .border(0.5, glass_rim(k, GlassRole::Quiet))
            .child(metric_cell(
                k,
                "VIDEO",
                &format_count(ingest.video_frames),
                live && ingest.video_frames > 0,
            ))
            .child(metric_cell(
                k,
                "AUDIO",
                &format_count(ingest.audio_frames),
                live && ingest.audio_frames > 0,
            ))
            .child(metric_cell(
                k,
                "TO KICK",
                &format_count(s.snapshot.kick.frames_sent),
                live && s.snapshot.kick.frames_sent > 0,
            ))
            .child(metric_cell(
                k,
                "TO YOUTUBE",
                &format_count(s.snapshot.youtube.frames_sent),
                live && s.snapshot.youtube.frames_sent > 0,
            )),
    )
}

/// Thousands-grouped counter: 1,234,567 — easier to read mid-stream than raw digits.
fn format_count(n: u64) -> String {
    let raw = n.to_string();
    let mut grouped = String::with_capacity(raw.len() + raw.len() / 3);
    for (idx, ch) in raw.chars().enumerate() {
        if idx > 0 && (raw.len() - idx).is_multiple_of(3) {
            grouped.push(',');
        }
        grouped.push(ch);
    }
    grouped
}

/// One platform card tuned for portrait width: header with dot, name, badge, and switch,
/// followed by live stats, host summary, or inline setup/error notice.
fn destination_card(k: &Kit, t: &TargetTelemetry, server_url: &str) -> El {
    let accent = hex(t.id.accent_hex()).unwrap_or(k.c.bg_accent);
    let live = matches!(t.status, TargetStatus::Live);
    let (badge_text, badge_variant) = match &t.status {
        TargetStatus::Live => ("LIVE".to_owned(), BadgeVariant::Success),
        TargetStatus::Connecting => ("CONNECTING".to_owned(), BadgeVariant::Accent),
        TargetStatus::Standby => {
            if t.configured {
                ("STANDBY".to_owned(), BadgeVariant::Neutral)
            } else {
                ("KEY NEEDED".to_owned(), BadgeVariant::Warning)
            }
        }
        TargetStatus::Reconnecting { attempt } => {
            (format!("RETRY #{attempt}"), BadgeVariant::Warning)
        }
        TargetStatus::Disabled => ("DISABLED".to_owned(), BadgeVariant::Subtle),
        TargetStatus::Error(_) => ("ERROR".to_owned(), BadgeVariant::Danger),
    };

    let target_id = t.id;
    let switch = Switch::new(t.enabled)
        .label(format!("Enable {}", t.id.name()))
        .hide_label()
        .on_toggle(move |s: &mut UiState| s.toggle_target(target_id))
        .build(k)
        .key(format!("switch-{}", t.id.name().to_lowercase()));

    let header_row = row()
        .w_full()
        .justify_between()
        .center_y()
        .gap(8.0)
        .child(
            row()
                .gap(8.0)
                .center_y()
                .child(el().size(10.0, 10.0).radius(5.0).fill(accent))
                .child(
                    text(t.id.name())
                        .font(k.ty.body_medium)
                        .color(k.c.text_base),
                )
                .child(
                    Badge::new(badge_text)
                        .variant(badge_variant)
                        .mono()
                        .build(k),
                ),
        )
        .child(switch);

    let stats = target_stats(t);
    let has_traffic = !stats.text.is_empty();
    let detail_el = if !t.configured {
        Some(
            text("Add server URL and stream key in Setup")
                .font(k.ty.caption())
                .color(if t.enabled {
                    k.c.warning.fg
                } else {
                    k.c.text_faint
                })
                .w_full(),
        )
    } else if !has_traffic {
        let url_display = if server_url.trim().is_empty() {
            "Not configured".to_owned()
        } else {
            server_url.trim().to_owned()
        };
        Some(
            text(url_display)
                .font(k.ty.mono)
                .color(k.c.text_faint)
                .truncate()
                .w_full(),
        )
    } else {
        None
    };

    let mut card = channel_strip(k, accent, live)
        .key(format!("card-{}", t.id.name().to_lowercase()))
        .label(format!("{}: {}", t.id.name(), stats.text))
        .gap(8.0)
        .child(header_row);

    if let Some(detail) = detail_el {
        card = card.child(detail);
    } else {
        // Live stats as a three-cell console readout (bitrate / sent / dropped).
        let dropped_color = if t.dropped_frames > 0 {
            k.c.warning.fg
        } else {
            k.c.text_muted
        };
        card = card.child(
            row()
                .w_full()
                .px(10.0)
                .py(8.0)
                .gap(8.0)
                .radius(k.radius.md)
                .fill(inset_fill(k))
                .border(
                    0.5,
                    if stats.degraded {
                        k.c.warning.fg.alpha(0.45)
                    } else {
                        glass_rim(k, GlassRole::Quiet)
                    },
                )
                .child(stat_cell(
                    k,
                    "BITRATE",
                    &format_bitrate(t.bitrate_kbps),
                    if t.bitrate_kbps > 0.0 {
                        k.c.text_base
                    } else {
                        k.c.text_muted
                    },
                ))
                .child(stat_cell(
                    k,
                    "SENT",
                    &format_bytes(t.total_bytes),
                    if t.total_bytes > 0 {
                        k.c.text_base
                    } else {
                        k.c.text_muted
                    },
                ))
                .child(stat_cell(
                    k,
                    "DROPPED",
                    &t.dropped_frames.to_string(),
                    dropped_color,
                )),
        );
        if t.reconnects > 0 {
            card = card.child(
                text(format!("{} reconnects this session", t.reconnects))
                    .font(k.ty.caption())
                    .color(k.c.warning.fg)
                    .w_full(),
            );
        }
    }

    if let Some(err) = &t.last_error {
        card = card.child(
            text(err.as_str())
                .font(k.ty.caption())
                .color(k.c.danger.fg)
                .wrap()
                .w_full(),
        );
    }

    card
}

/// A destination card as a frosted broadcast channel strip: a 3pt brand-coloured
/// edge on the left, a faint brand wash bleeding in from it, and the same blurred
/// glass pane as the other cards.
fn channel_strip(k: &Kit, accent: Color, live: bool) -> El {
    let e = col()
        .w_full()
        .padding(18.0)
        .radius(18.0)
        .fill(glass_fill(k, GlassRole::Panel))
        .linear_gradient(
            std::f32::consts::FRAC_PI_2,
            [
                (0.0, accent.alpha(if live { 0.16 } else { 0.06 })),
                (0.55, Color::TRANSPARENT),
            ],
        )
        .border_sides(
            [0.0, 0.0, 0.0, 3.0],
            if live { accent } else { accent.alpha(0.28) },
        );
    let e = if k.dark {
        e.backdrop_blur(if glass_enabled() { 22.0 } else { 16.0 })
            .border_gradient(
                1.0,
                k.c.white.alpha(if glass_enabled() { 0.34 } else { 0.24 }),
                k.c.white.alpha(0.05),
            )
    } else {
        e.border(0.5, glass_rim(k, GlassRole::Panel))
    };
    k.elevate(e, &k.elevation.raised)
}

/// Ghost copy icon button that writes `text` to the clipboard and confirms in the banner.
/// Views rebuild every frame, so the captured text is always the field's current value.
fn copy_button(k: &Kit, text: String, confirm: &'static str, key: &'static str) -> El {
    IconButton::new(k.glyph.copy)
        .control_size(ControlSize::Small)
        .variant(IconButtonVariant::Ghost)
        .label(confirm)
        .help(confirm)
        .on_press_tx(move |s: &mut UiState, tx: &mut Tx| {
            tx.copy(text.clone());
            s.status_banner = Some((true, confirm.to_owned()));
        })
        .build(k)
        .key(key)
}

/// A destination's server URL input, with its validation error.
#[allow(clippy::too_many_arguments)]
fn url_field(
    k: &Kit,
    label: &str,
    edit: &TextEdit,
    placeholder: &str,
    invalid: bool,
    error: Option<&str>,
    key: &str,
    lens: impl Fn(&mut UiState) -> &mut TextEdit + 'static,
    on_change: impl Fn(&mut UiState, &mut Tx) + 'static,
) -> El {
    Field::new()
        .label(label)
        .control(
            TextInput::new(edit)
                .label(label)
                .placeholder(placeholder)
                .width(None)
                .text_style(k.ty.mono)
                .invalid(invalid)
                .trailing(copy_button(
                    k,
                    edit.text.trim().to_owned(),
                    "Copied server URL",
                    "copy-url",
                ))
                .on_edit(lens)
                .on_change(on_change)
                .build(k)
                .key(key),
        )
        .error_opt(error)
        .build(k)
}

/// A masked stream key input with an icon Show/Hide button.
#[allow(clippy::too_many_arguments)]
fn secret_field(
    k: &Kit,
    label: &str,
    edit: &TextEdit,
    revealed: bool,
    key: &str,
    lens: impl Fn(&mut UiState) -> &mut TextEdit + 'static,
    on_reveal: impl Fn(&mut UiState) + 'static,
) -> El {
    Field::new()
        .label(label)
        .control(
            TextInput::new(edit)
                .label(label)
                .placeholder("Paste stream key")
                .width(None)
                .text_style(k.ty.mono)
                .secure()
                .revealed(revealed)
                .trailing(
                    row()
                        .gap(4.0)
                        .center_y()
                        .child(
                            IconButton::new(if revealed {
                                k.glyph.eye_off
                            } else {
                                k.glyph.eye
                            })
                            .control_size(ControlSize::Small)
                            .variant(IconButtonVariant::Ghost)
                            .label(if revealed {
                                "Hide stream key"
                            } else {
                                "Show stream key"
                            })
                            .help(if revealed { "Hide" } else { "Show" })
                            .on_press(on_reveal)
                            .build(k),
                        )
                        .child(copy_button(
                            k,
                            edit.text.trim().to_owned(),
                            "Copied stream key",
                            "copy-key",
                        )),
                )
                .on_edit(lens)
                .build(k)
                .key(key),
        )
        .build(k)
}

/// The platform's colour dot as a tally light: bright with a glow while the channel is
/// enabled, dim and flat otherwise — matching the strip edge's on/off language. Sits in a
/// Collapsible's leading slot, so it toggles the section with the rest of the trigger.
fn tally_dot(accent: Color, enabled: bool) -> El {
    el().size(10.0, 10.0)
        .radius(5.0)
        .fill(if enabled { accent } else { accent.alpha(0.3) })
        .shadow(
            0.0,
            3.0,
            if enabled {
                accent.alpha(0.45)
            } else {
                Color::TRANSPARENT
            },
        )
}

/// Readiness badge shown in an integration card's header while editing the form:
/// label plus (ink, fill, border) colours, all plain values so the header closure
/// can stay `'static`.
fn integration_badge(
    k: &Kit,
    enabled: bool,
    url: &str,
    key: &str,
) -> (&'static str, Color, Color, Color) {
    if !enabled {
        ("OFF", k.c.text_muted, k.c.layer_02, k.c.border_muted)
    } else if url.trim().is_empty() || key.trim().is_empty() {
        (
            "KEY NEEDED",
            k.c.warning.fg,
            k.c.warning.bg,
            k.c.warning.border,
        )
    } else {
        ("READY", k.c.success.fg, k.c.success.bg, k.c.success.border)
    }
}

/// Small pill used inside a Collapsible header (which cannot borrow the Kit).
fn header_chip(label: &'static str, fg: Color, bg: Color, border: Color, font: TextStyle) -> El {
    row()
        .center_y()
        .h(18.0)
        .px(6.0)
        .radius(4.0)
        .fill(bg)
        .border(0.5, border)
        .child(
            text(label)
                .font(TextStyle {
                    size: 10.0,
                    weight: 700.0,
                    line_height: 12.0,
                    tracking: 0.4,
                    ..font
                })
                .color(fg),
        )
}

/// Trailing control of an integration header: muted caption + switch, kept outside
/// the collapsible trigger so flipping it never folds the section.
fn enabled_switch(k: &Kit, on: bool, key: &'static str, on_toggle: fn(&mut UiState)) -> El {
    row()
        .gap(8.0)
        .center_y()
        .child(text("Enabled").font(k.ty.caption()).color(k.c.text_faint))
        .child(
            Switch::new(on)
                .label("Enabled")
                .hide_label()
                .on_toggle(on_toggle)
                .build(k)
                .key(key),
        )
}

/// True when the Setup form holds edits that have not been saved to the config yet.
pub(crate) fn has_unsaved_changes(s: &UiState) -> bool {
    let c = &s.config;
    let bind = {
        let raw = s.bind_addr_edit.text.trim();
        if raw.is_empty() { "127.0.0.1" } else { raw }
    };
    let app_name = {
        let raw = s.app_name_edit.text.trim().trim_matches('/');
        if raw.is_empty() { "live" } else { raw }
    };
    let port = s.port_edit.text.trim().parse::<u16>().ok();
    let queue_cap = s
        .queue_cap_edit
        .text
        .trim()
        .parse::<usize>()
        .unwrap_or(512)
        .clamp(64, 8192);
    let socket_buf = s
        .socket_buf_edit
        .text
        .trim()
        .parse::<usize>()
        .unwrap_or(1024)
        .clamp(64, 16384);
    let reconnect_ms = s
        .reconnect_ms_edit
        .text
        .trim()
        .parse::<u64>()
        .unwrap_or(1000)
        .clamp(250, 30_000);

    bind != c.ingest.bind_addr.trim()
        || port != Some(c.ingest.port)
        || app_name != c.ingest.app_name.trim().trim_matches('/')
        || s.local_key_edit.text.trim() != c.ingest.stream_key.trim()
        || s.auto_start != c.ingest.auto_start
        || s.kick_enabled_draft != c.kick.enabled
        || s.kick_url_edit.text.trim() != c.kick.server_url.trim()
        || s.kick_key_edit.text.trim() != c.kick.stream_key.trim()
        || s.yt_enabled_draft != c.youtube.enabled
        || s.yt_url_edit.text.trim() != c.youtube.server_url.trim()
        || s.yt_key_edit.text.trim() != c.youtube.stream_key.trim()
        || queue_cap != c.perf.queue_capacity
        || socket_buf != c.perf.socket_buffer_kb
        || reconnect_ms != c.perf.reconnect_delay_ms
}

/// YouTube's two standard ingest endpoints as a stateful picker.
fn youtube_protocol_picker(s: &UiState, k: &Kit) -> El {
    let trimmed = s.yt_url_edit.text.trim().to_ascii_lowercase();
    let use_rtmps = trimmed.starts_with("rtmps://");
    SegmentedControl::new(&["RTMP", "RTMPS"], Some(usize::from(use_rtmps)))
        .label("YouTube protocol")
        .fit()
        .on_pick(|s: &mut UiState, idx, _| {
            s.yt_url_edit = TextEdit::new(if idx == 0 {
                DEFAULT_YOUTUBE_RTMP_URL
            } else {
                DEFAULT_YOUTUBE_RTMPS_URL
            });
            s.err_yt_url = None;
        })
        .build(k)
        .key("yt-protocol")
}

fn config_view(s: &UiState, k: &Kit) -> El {
    // Every field edits a form draft; nothing reaches the engine until Save & Apply.
    // Channel strips like the Live tab: the brand edge lights when the channel is on.
    // Each integration folds its connection details behind its header row; the Enabled
    // switch sits in the Collapsible's trailing slot, outside the trigger, so flipping it
    // never collapses the section.
    let kick_accent = hex(TargetId::Kick.accent_hex()).unwrap_or(k.c.bg_accent);
    let (kick_status, ks_fg, ks_bg, ks_border) = integration_badge(
        k,
        s.kick_enabled_draft,
        &s.kick_url_edit.text,
        &s.kick_key_edit.text,
    );
    let ks_font = k.ty.mono;
    let kick_card = channel_strip(k, kick_accent, s.kick_enabled_draft)
        .key("config-kick")
        .gap(12.0)
        .child(
            Collapsible::new("Kick", s.kick_open)
                .arrow_always()
                .arrow_end()
                .leading(tally_dot(kick_accent, s.kick_enabled_draft))
                .title_with(move |font, ink| {
                    row()
                        .gap(8.0)
                        .center_y()
                        .child(text("Kick").font(font).color(ink))
                        .child(header_chip(kick_status, ks_fg, ks_bg, ks_border, ks_font))
                })
                .trailing(enabled_switch(
                    k,
                    s.kick_enabled_draft,
                    "kick-enabled-switch",
                    |s| s.kick_enabled_draft = !s.kick_enabled_draft,
                ))
                .on_toggle(|s: &mut UiState| s.kick_open = !s.kick_open)
                .child(
                    col()
                        .w_full()
                        .gap(12.0)
                        .child(url_field(
                            k,
                            "Kick Server URL",
                            &s.kick_url_edit,
                            "rtmps://…",
                            s.err_kick_url.is_some(),
                            s.err_kick_url.as_deref(),
                            "kick-url-input",
                            |s: &mut UiState| &mut s.kick_url_edit,
                            |s: &mut UiState, _| s.err_kick_url = None,
                        ))
                        .child(secret_field(
                            k,
                            "Kick Stream Key",
                            &s.kick_key_edit,
                            s.reveal_kick_key,
                            "kick-key-input",
                            |s: &mut UiState| &mut s.kick_key_edit,
                            |s: &mut UiState| s.reveal_kick_key = !s.reveal_kick_key,
                        )),
                )
                .build(k)
                .key("kick-details"),
        );

    let yt_accent = hex(TargetId::YouTube.accent_hex()).unwrap_or(k.c.bg_accent);
    let (yt_status, ys_fg, ys_bg, ys_border) = integration_badge(
        k,
        s.yt_enabled_draft,
        &s.yt_url_edit.text,
        &s.yt_key_edit.text,
    );
    let ys_font = k.ty.mono;
    let yt_card = channel_strip(k, yt_accent, s.yt_enabled_draft)
        .key("config-youtube")
        .gap(12.0)
        .child(
            Collapsible::new("YouTube", s.youtube_open)
                .arrow_always()
                .arrow_end()
                .leading(tally_dot(yt_accent, s.yt_enabled_draft))
                .title_with(move |font, ink| {
                    row()
                        .gap(8.0)
                        .center_y()
                        .child(text("YouTube").font(font).color(ink))
                        .child(header_chip(yt_status, ys_fg, ys_bg, ys_border, ys_font))
                })
                .trailing(enabled_switch(
                    k,
                    s.yt_enabled_draft,
                    "yt-enabled-switch",
                    |s| s.yt_enabled_draft = !s.yt_enabled_draft,
                ))
                .on_toggle(|s: &mut UiState| s.youtube_open = !s.youtube_open)
                .child(
                    col()
                        .w_full()
                        .gap(12.0)
                        .child(
                            row()
                                .w_full()
                                .justify_between()
                                .center_y()
                                .child(text("Protocol").font(k.ty.ui).color(k.c.text_muted))
                                .child(youtube_protocol_picker(s, k)),
                        )
                        .child(url_field(
                            k,
                            "YouTube Server URL",
                            &s.yt_url_edit,
                            "rtmp://… or rtmps://…",
                            s.err_yt_url.is_some(),
                            s.err_yt_url.as_deref(),
                            "yt-url-input",
                            |s: &mut UiState| &mut s.yt_url_edit,
                            |s: &mut UiState, _| s.err_yt_url = None,
                        ))
                        .child(secret_field(
                            k,
                            "YouTube Stream Key",
                            &s.yt_key_edit,
                            s.reveal_yt_key,
                            "yt-key-input",
                            |s: &mut UiState| &mut s.yt_key_edit,
                            |s: &mut UiState| s.reveal_yt_key = !s.reveal_yt_key,
                        )),
                )
                .build(k)
                .key("yt-details"),
        );

    col()
        .key("config-pane")
        .w_full()
        .gap(14.0)
        .child(kick_card)
        .child(yt_card)
        .child(advanced_section(s, k))
        .child(
            row().w_full().justify_center().pt(4.0).child(
                text(format!("Relaybit v{}", env!("CARGO_PKG_VERSION")))
                    .font(k.ty.caption())
                    .color(k.c.text_faint),
            ),
        )
}

/// Technical settings folded away until asked for, laid out for narrow portrait width.
/// Grouped into two labelled sub-sections so the fold opens to structure, not a list.
fn advanced_section(s: &UiState, k: &Kit) -> El {
    let group_label = |label: &str, k: &Kit| eyebrow(label, k.c.text_faint, k);

    let fields = col()
        .w_full()
        .pt(8.0)
        .gap(12.0)
        .child(group_label("LOCAL INGEST SERVER", k))
        .child(
            Field::new()
                .label("Bind Address")
                .control(
                    TextInput::new(&s.bind_addr_edit)
                        .label("Bind Address")
                        .placeholder("127.0.0.1")
                        .width(None)
                        .text_style(k.ty.mono)
                        .on_edit(|s: &mut UiState| &mut s.bind_addr_edit)
                        .build(k),
                )
                .build(k),
        )
        .child(advanced_port_app_row(s, k))
        .child(advanced_local_key_field(s, k))
        .child(
            Switch::new(s.auto_start)
                .label("Auto-start local server on launch")
                .on_toggle(|s: &mut UiState| s.auto_start = !s.auto_start)
                .build(k),
        )
        .child(Divider::horizontal().build(k))
        .child(group_label("ENGINE TUNING", k))
        .child(advanced_perf_row(s, k))
        .child(
            Field::new()
                .label("Reconnect Delay (ms)")
                .control(
                    TextInput::new(&s.reconnect_ms_edit)
                        .label("Reconnect Backoff")
                        .width(None)
                        .text_style(k.ty.mono)
                        .on_edit(|s: &mut UiState| &mut s.reconnect_ms_edit)
                        .build(k),
                )
                .build(k),
        );

    surface_card_compact(k).key("config-advanced").child(
        Collapsible::new("Advanced & Local Ingest", s.advanced_open)
            .arrow_always()
            .arrow_end()
            .on_toggle(|s: &mut UiState| s.advanced_open = !s.advanced_open)
            .child(fields)
            .build(k),
    )
}

fn advanced_port_app_row(s: &UiState, k: &Kit) -> El {
    let port = col().grow(1.0).shrink().min_w(0.0).child(
        Field::new()
            .label("Port")
            .control(
                TextInput::new(&s.port_edit)
                    .label("RTMP Port")
                    .placeholder("1935")
                    .width(None)
                    .text_style(k.ty.mono)
                    .invalid(s.err_port.is_some())
                    .on_edit(|s: &mut UiState| &mut s.port_edit)
                    .on_change(|s: &mut UiState, _| s.err_port = None)
                    .build(k),
            )
            .error_opt(s.err_port.as_deref())
            .build(k),
    );
    let app = col().grow(1.0).shrink().min_w(0.0).child(
        Field::new()
            .label("App Path")
            .control(
                TextInput::new(&s.app_name_edit)
                    .label("App Path")
                    .placeholder("live")
                    .width(None)
                    .text_style(k.ty.mono)
                    .on_edit(|s: &mut UiState| &mut s.app_name_edit)
                    .build(k),
            )
            .build(k),
    );

    row().w_full().gap(10.0).child(port).child(app)
}

fn advanced_local_key_field(s: &UiState, k: &Kit) -> El {
    Field::new()
        .label("Local OBS Stream Key")
        .control(
            TextInput::new(&s.local_key_edit)
                .label("Local OBS Stream Key")
                .width(None)
                .text_style(k.ty.mono)
                .secure()
                .revealed(s.reveal_local_key)
                .trailing(
                    row()
                        .gap(4.0)
                        .center_y()
                        .child(
                            IconButton::new(if s.reveal_local_key {
                                k.glyph.eye_off
                            } else {
                                k.glyph.eye
                            })
                            .control_size(ControlSize::Small)
                            .variant(IconButtonVariant::Ghost)
                            .label(if s.reveal_local_key {
                                "Hide key"
                            } else {
                                "Show key"
                            })
                            .help(if s.reveal_local_key {
                                "Hide stream key"
                            } else {
                                "Show stream key"
                            })
                            .on_press(|s: &mut UiState| s.reveal_local_key = !s.reveal_local_key)
                            .build(k)
                            .key("toggle-advanced-local-key"),
                        )
                        .child(
                            IconButton::new(k.glyph.copy)
                                .control_size(ControlSize::Small)
                                .variant(IconButtonVariant::Ghost)
                                .label("Copy local stream key")
                                .help("Copy local stream key")
                                .on_press_tx(move |s: &mut UiState, tx: &mut Tx| {
                                    tx.copy(s.local_key_edit.text.trim().to_owned());
                                    s.status_banner =
                                        Some((true, "Copied OBS Stream Key".to_owned()));
                                })
                                .build(k)
                                .key("copy-advanced-local-key"),
                        )
                        .child(
                            Button::new("New Key")
                                .control_size(ControlSize::Small)
                                .variant(ButtonVariant::Ghost)
                                .on_press(|s: &mut UiState| {
                                    let next = generate_stream_key();
                                    s.local_key_edit = TextEdit::new(&next);
                                })
                                .build(k),
                        ),
                )
                .on_edit(|s: &mut UiState| &mut s.local_key_edit)
                .build(k),
        )
        .build(k)
}

fn advanced_perf_row(s: &UiState, k: &Kit) -> El {
    row()
        .w_full()
        .gap(10.0)
        .child(
            col().grow(1.0).shrink().min_w(0.0).child(
                Field::new()
                    .label("Queue (pkts)")
                    .control(
                        TextInput::new(&s.queue_cap_edit)
                            .label("Queue Capacity")
                            .width(None)
                            .text_style(k.ty.mono)
                            .on_edit(|s: &mut UiState| &mut s.queue_cap_edit)
                            .build(k),
                    )
                    .build(k),
            ),
        )
        .child(
            col().grow(1.0).shrink().min_w(0.0).child(
                Field::new()
                    .label("Socket (KiB)")
                    .control(
                        TextInput::new(&s.socket_buf_edit)
                            .label("Socket Buffer")
                            .width(None)
                            .text_style(k.ty.mono)
                            .on_edit(|s: &mut UiState| &mut s.socket_buf_edit)
                            .build(k),
                    )
                    .build(k),
            ),
        )
}

/// Pinned Setup footer bar so Save & Apply stays reachable regardless of scroll position.
fn config_actions(s: &UiState, k: &Kit) -> El {
    let dirty = has_unsaved_changes(s);
    let (dot, status_text, status_color) = if dirty {
        (k.c.warning.fg, "Unsaved changes", k.c.warning.fg)
    } else {
        (
            k.c.success.fg.alpha(0.65),
            "All changes saved",
            k.c.text_faint,
        )
    };
    let footer = row()
        .key("config-actions")
        .w_full()
        .px(16.0)
        .py(12.0)
        .fill(glass_bar_fill(k))
        .border_sides(
            [1.0, 0.0, 0.0, 0.0],
            if k.dark {
                k.c.white.alpha(0.10)
            } else {
                k.c.border_muted
            },
        )
        .justify_between()
        .center_y()
        .gap(10.0)
        .child(
            row()
                .key("config-save-state")
                .gap(6.0)
                .center_y()
                .child(el().size(6.0, 6.0).radius(3.0).fill(dot))
                .child(
                    text(status_text)
                        .font(k.ty.caption())
                        .color(status_color)
                        .truncate()
                        .shrink()
                        .min_w(0.0),
                ),
        )
        .child(
            row()
                .gap(10.0)
                .center_y()
                .child(
                    Button::new("Reset")
                        .control_size(ControlSize::Large)
                        .variant(ButtonVariant::Outline)
                        .on_press(|s: &mut UiState| {
                            s.sync_form_from_config();
                            s.status_banner = None;
                        })
                        .build(k)
                        .key("reset-config-btn"),
                )
                .child(
                    Button::new("Save & Apply")
                        .control_size(ControlSize::Large)
                        .variant(ButtonVariant::Contrast)
                        .on_press(|s: &mut UiState| s.save_and_apply_config())
                        .build(k)
                        .key("save-config-btn"),
                ),
        );
    if k.dark {
        footer.backdrop_blur(18.0)
    } else {
        footer
    }
}

/// Log source in the platform's brand colour (Kick green, YouTube red); the app
/// accent for everything else, so sources scan at a glance like the cards do.
fn log_source_color(source: &str, k: &Kit) -> Color {
    match source {
        "Kick" => hex(TargetId::Kick.accent_hex()).unwrap_or(k.c.text_accent),
        "YouTube" => hex(TargetId::YouTube.accent_hex()).unwrap_or(k.c.text_accent),
        _ => k.c.text_accent,
    }
}

fn logs_view(s: &UiState, k: &Kit) -> El {
    let total = s.snapshot.logs.len();
    let warnings = s
        .snapshot
        .logs
        .iter()
        .filter(|e| e.level == LogLevel::Warn)
        .count();
    let errors = s
        .snapshot
        .logs
        .iter()
        .filter(|e| e.level == LogLevel::Error)
        .count();
    let visible: Vec<&LogEntry> = s
        .snapshot
        .logs
        .iter()
        .filter(|e| s.log_filter.accepts(e.level))
        .collect();

    let mut list = col().key("log-rows").w_full().gap(10.0);
    if total == 0 {
        // Empty console: the server's first log line tells people exactly what to do next.
        list = list.child(
            col()
                .w_full()
                .gap(6.0)
                .pt(8.0)
                .child(
                    text("The console is clear")
                        .font(k.ty.body_medium)
                        .color(k.c.text_base),
                )
                .child(
                    text(
                        "Every handshake and relay event lands here. Start streaming from OBS to see it come alive.",
                    )
                    .font(k.ty.caption())
                    .color(k.c.text_muted)
                    .wrap()
                    .w_full(),
                ),
        );
    } else if visible.is_empty() {
        let (title, hint) = match s.log_filter {
            LogFilter::Warnings => (
                "No warnings or errors",
                "Nothing degraded so far — the stream is running clean.",
            ),
            LogFilter::Errors => ("No errors", "Every handshake and relay attempt succeeded."),
            LogFilter::All => ("No events", ""),
        };
        list = list.child(
            col()
                .w_full()
                .gap(6.0)
                .pt(8.0)
                .child(text(title).font(k.ty.body_medium).color(k.c.text_base))
                .child(
                    text(hint)
                        .font(k.ty.caption())
                        .color(k.c.text_muted)
                        .wrap()
                        .w_full(),
                ),
        );
    } else {
        for (idx, entry) in visible.iter().enumerate() {
            let (lvl_color, lvl_bg, lvl_letter) = match entry.level {
                LogLevel::Info => (k.c.text_faint, k.c.layer_02, "I"),
                LogLevel::Warn => (k.c.warning.fg, k.c.warning.bg, "W"),
                LogLevel::Error => (k.c.danger.fg, k.c.danger.bg, "E"),
            };
            if idx > 0 {
                list = list.child(Divider::horizontal().build(k));
            }
            // Console row: a severity badge on the left, the source in its brand
            // colour, then the message; INFO stays dim so problems stand out.
            list = list.child(
                row()
                    .key(format!("log-{}", entry.seq))
                    .w_full()
                    .gap(10.0)
                    .child(
                        el().size(18.0, 18.0)
                            .radius(5.0)
                            .center()
                            .fill(lvl_bg)
                            .child(
                                text(lvl_letter)
                                    .font(TextStyle {
                                        size: 10.0,
                                        weight: 800.0,
                                        line_height: 12.0,
                                        ..k.ty.mono
                                    })
                                    .color(lvl_color),
                            ),
                    )
                    .child(
                        col()
                            .grow(1.0)
                            .shrink()
                            .min_w(0.0)
                            .gap(3.0)
                            .child(
                                row()
                                    .w_full()
                                    .gap(8.0)
                                    .center_y()
                                    .child(
                                        text(entry.source.as_str())
                                            .font(k.ty.mono)
                                            .color(log_source_color(&entry.source, k))
                                            .truncate()
                                            .shrink()
                                            .min_w(0.0),
                                    )
                                    .child(spacer())
                                    .child(
                                        text(entry.timestamp.as_str())
                                            .font(k.ty.mono)
                                            .color(k.c.text_faint),
                                    ),
                            )
                            .child(
                                text(entry.message.as_str())
                                    .font(k.ty.mono)
                                    .color(if entry.level == LogLevel::Info {
                                        k.c.text_muted
                                    } else {
                                        k.c.text_base
                                    })
                                    .wrap()
                                    .w_full(),
                            ),
                    ),
            );
        }
    }

    let filter = SegmentedControl::new(
        &[
            format!("All {total}"),
            format!("Warn {warnings}"),
            format!("Error {errors}"),
        ],
        Some(s.log_filter.index()),
    )
    .label("Log severity filter")
    .fit()
    .on_pick(|s: &mut UiState, idx, _| s.log_filter = LogFilter::from_index(idx))
    .build(k)
    .key("log-filter");

    surface_card_compact(k)
        .key("logs-pane")
        .grow(1.0)
        .min_h(0.0)
        .gap(10.0)
        .child(
            row()
                .w_full()
                .justify_between()
                .center_y()
                .gap(8.0)
                .child(
                    text("Event Log")
                        .font(k.ty.body_medium)
                        .color(k.c.text_base)
                        .shrink(),
                )
                .child(
                    row().gap(6.0).center_y().child(filter).child(
                        Button::new("Clear")
                            .control_size(ControlSize::Small)
                            .variant(ButtonVariant::Ghost)
                            .on_press(|s: &mut UiState| {
                                if let Some(tx) = &s.engine_tx {
                                    let _ = tx.send(EngineCommand::ClearLogs);
                                } else {
                                    s.snapshot.logs.clear();
                                }
                            })
                            .build(k)
                            .key("clear-logs-btn"),
                    ),
                ),
        )
        .child(Divider::horizontal().build(k))
        .child(
            k.scroll_bar(
                col()
                    .w_full()
                    .grow(1.0)
                    .min_h(0.0)
                    .scroll(ScrollSpec::stick_bottom())
                    .child(list),
            ),
        )
}

/// A card that reads as a frosted glass pane: the canvas behind it is blurred,
/// a translucent tint is laid over the blur, and a bright top-edge sheen plus a
/// hairline rim catch the light. Stronger translucency while the OS Acrylic
/// backdrop is live; light themes keep the solid raised slab.
fn depth_card(k: &Kit, padding: f32, role: GlassRole) -> El {
    let glass = glass_enabled();
    let radius = match role {
        GlassRole::Hero => 20.0,
        GlassRole::Panel => 18.0,
        GlassRole::Quiet => 16.0,
    };
    let e = col()
        .w_full()
        .padding(padding)
        .radius(radius)
        .fill(glass_fill(k, role));
    let e = if k.dark {
        let sheen = match (glass, role) {
            (true, GlassRole::Hero) => 0.42,
            (true, GlassRole::Panel) => 0.30,
            (true, GlassRole::Quiet) => 0.22,
            (false, GlassRole::Hero) => 0.32,
            (false, GlassRole::Panel) => 0.22,
            (false, GlassRole::Quiet) => 0.16,
        };
        e.backdrop_blur(if glass { 24.0 } else { 18.0 })
            .border_gradient(1.0, k.c.white.alpha(sheen), k.c.white.alpha(0.05))
    } else {
        e.border(0.5, glass_rim(k, role))
    };
    k.elevate(e, &k.elevation.raised)
}

fn surface_card(k: &Kit) -> El {
    depth_card(k, 18.0, GlassRole::Hero)
}

fn surface_card_compact(k: &Kit) -> El {
    depth_card(k, 16.0, GlassRole::Quiet)
}

// Whether the OS window backdrop (Acrylic) is live this frame. Views set it in
// `view()` from `cx.window_backdrop()`; helpers read it to thin the glass fills
// further so the desktop material shows through. Thread-local so parallel
// headless runtimes never observe each other's frame state.
thread_local! {
    static GLASS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn glass_enabled() -> bool {
    GLASS.with(std::cell::Cell::get)
}

/// Glass surfaces come in three roles so the window keeps a clear hierarchy while
/// translucent: `Hero` (the status console — most solid, most contrast), `Panel`
/// (destination cards and setup strips), and `Quiet` (session strip, logs shell).
/// Text ink likewise lifts one step on glass, since the backdrop adds noise.
#[derive(Clone, Copy, PartialEq, Eq)]
enum GlassRole {
    Hero,
    Panel,
    Quiet,
}

/// Card surface fill for a role: more opaque = more important. On dark themes the
/// fill is always a translucent tint over the blurred canvas; the OS-backdrop mode
/// thins it further so the desktop material shows through.
fn glass_fill(k: &Kit, role: GlassRole) -> Color {
    if !k.dark {
        return k.c.bg_base;
    }
    let live = glass_enabled();
    let a = match (live, role) {
        (true, GlassRole::Hero) => 0.50,
        (true, GlassRole::Panel) => 0.38,
        (true, GlassRole::Quiet) => 0.28,
        (false, GlassRole::Hero) => 0.58,
        (false, GlassRole::Panel) => 0.46,
        (false, GlassRole::Quiet) => 0.36,
    };
    k.c.bg_base.alpha(a)
}

/// Hairline rim for a role: hero edges bright, quiet edges almost invisible.
fn glass_rim(k: &Kit, role: GlassRole) -> Color {
    if !k.dark {
        return k.c.border_muted;
    }
    let boost = if glass_enabled() { 0.08 } else { 0.0 };
    match role {
        GlassRole::Hero => k.c.white.alpha(0.26 + boost),
        GlassRole::Panel => k.c.white.alpha(0.18 + boost),
        GlassRole::Quiet => k.c.white.alpha(0.12 + boost),
    }
}

/// Fill for frosted chrome bars (header rail, pinned Setup footer).
fn glass_bar_fill(k: &Kit) -> Color {
    if !k.dark {
        return k.c.bg_base;
    }
    k.c.bg_base.alpha(if glass_enabled() { 0.34 } else { 0.44 })
}

/// Ink for small faint labels: on glass `text_faint` drowns in backdrop noise, so
/// it steps up to `text_muted`; opaque stays as before.
fn ink_faint(k: &Kit) -> Color {
    if glass_enabled() {
        k.c.text_muted
    } else {
        k.c.text_faint
    }
}

/// A destination's stats line, or an empty string when it has nothing worth reading.
/// A destination card's stat line: text plus whether drops/reconnects should tint it.
struct TargetStats {
    text: String,
    degraded: bool,
}

fn target_stats(t: &TargetTelemetry) -> TargetStats {
    let mut parts = Vec::new();
    if t.total_bytes > 0 || t.dropped_frames > 0 {
        parts.push(format_bitrate(t.bitrate_kbps));
        parts.push(format!("{} sent", format_bytes(t.total_bytes)));
        parts.push(format!("{} dropped", t.dropped_frames));
    }
    if t.reconnects > 0 {
        parts.push(format!("{} reconnects", t.reconnects));
    }
    TargetStats {
        text: parts.join("  ·  "),
        degraded: t.dropped_frames > 0 || t.reconnects > 0,
    }
}

fn format_bitrate(kbps: f64) -> String {
    if kbps >= 1000.0 {
        format!("{:.2} Mbps", kbps / 1000.0)
    } else if kbps > 0.0 {
        format!("{kbps:.0} kbps")
    } else {
        "0 kbps".to_owned()
    }
}

fn format_bytes(bytes: u64) -> String {
    const KB: f64 = 1024.0;
    const MB: f64 = 1024.0 * 1024.0;
    const GB: f64 = 1024.0 * 1024.0 * 1024.0;
    let b = bytes as f64;
    if b >= GB {
        format!("{:.2} GB", b / GB)
    } else if b >= MB {
        format!("{:.1} MB", b / MB)
    } else if b >= KB {
        format!("{:.0} KB", b / KB)
    } else {
        format!("{bytes} B")
    }
}

fn format_duration(secs: u64) -> String {
    let h = secs / 3600;
    let m = (secs % 3600) / 60;
    let s = secs % 60;
    format!("{h:02}:{m:02}:{s:02}")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn telemetry(status: TargetStatus) -> TargetTelemetry {
        TargetTelemetry {
            id: TargetId::Kick,
            enabled: true,
            configured: true,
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

    #[test]
    fn a_destination_that_never_sent_anything_has_no_stats_line() {
        for status in [
            TargetStatus::Standby,
            TargetStatus::Connecting,
            TargetStatus::Disabled,
        ] {
            let stats = target_stats(&telemetry(status));
            assert_eq!(stats.text, "");
            assert!(!stats.degraded);
        }
    }

    #[test]
    fn a_live_destination_shows_bitrate_volume_and_drops() {
        let t = TargetTelemetry {
            bitrate_kbps: 6_238.2,
            total_bytes: 1_427_400_000,
            ..telemetry(TargetStatus::Live)
        };
        let stats = target_stats(&t);
        assert_eq!(stats.text, "6.24 Mbps  ·  1.33 GB sent  ·  0 dropped");
        assert!(!stats.degraded, "0 dropped and 0 reconnects is healthy");
    }

    #[test]
    fn a_reconnecting_destination_still_shows_what_it_sent_and_how_often_it_retried() {
        let t = TargetTelemetry {
            bitrate_kbps: 0.0,
            total_bytes: 900 * 1024,
            dropped_frames: 12,
            reconnects: 3,
            last_error: Some("TLS handshake failed".to_owned()),
            ..telemetry(TargetStatus::Reconnecting { attempt: 4 })
        };
        let stats = target_stats(&t);
        assert_eq!(
            stats.text,
            "0 kbps  ·  900 KB sent  ·  12 dropped  ·  3 reconnects"
        );
        assert!(stats.degraded, "drops and reconnects should tint the line");
    }

    #[test]
    fn drops_show_even_when_nothing_was_sent() {
        let t = TargetTelemetry {
            dropped_frames: 4,
            ..telemetry(TargetStatus::Standby)
        };
        let stats = target_stats(&t);
        assert_eq!(stats.text, "0 kbps  ·  0 B sent  ·  4 dropped");
        assert!(stats.degraded);
    }
}
