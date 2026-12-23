//! Persistent application configuration, secure local stream key generation,
//! and RTMP/RTMPS URL parsing for Kick, YouTube, and local OBS ingest.

use std::fs;
use std::path::PathBuf;

use directories::ProjectDirs;
use rand::RngCore;
use rand::rngs::OsRng;
use serde::{Deserialize, Serialize};
use url::Url;

pub const DEFAULT_KICK_URL: &str = "rtmps://fa723fc1b171.global-contribute.live-video.net:443/app";
pub const DEFAULT_YOUTUBE_RTMP_URL: &str = "rtmp://a.rtmp.youtube.com/live2";
pub const DEFAULT_YOUTUBE_RTMPS_URL: &str = "rtmps://a.rtmps.youtube.com/live2";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct IngestConfig {
    pub bind_addr: String,
    pub port: u16,
    pub app_name: String,
    pub stream_key: String,
    pub auto_start: bool,
}

impl Default for IngestConfig {
    fn default() -> Self {
        Self {
            bind_addr: "127.0.0.1".to_owned(),
            port: 1935,
            app_name: "live".to_owned(),
            stream_key: generate_stream_key(),
            auto_start: true,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct TargetConfig {
    pub enabled: bool,
    pub server_url: String,
    pub stream_key: String,
}

impl Default for TargetConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            server_url: String::new(),
            stream_key: String::new(),
        }
    }
}

impl TargetConfig {
    pub fn kick_default() -> Self {
        Self {
            enabled: true,
            server_url: DEFAULT_KICK_URL.to_owned(),
            stream_key: String::new(),
        }
    }

    pub fn youtube_default() -> Self {
        Self {
            enabled: true,
            server_url: DEFAULT_YOUTUBE_RTMP_URL.to_owned(),
            stream_key: String::new(),
        }
    }

    pub fn is_configured(&self) -> bool {
        !self.server_url.trim().is_empty() && !self.stream_key.trim().is_empty()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct PerfConfig {
    /// Bounded per-target packet queue depth (isolates slow upstreams).
    pub queue_capacity: usize,
    /// Initial reconnect delay in milliseconds (doubles up to 15s).
    pub reconnect_delay_ms: u64,
    /// OS socket send/receive buffer size in KiB.
    pub socket_buffer_kb: usize,
}

impl Default for PerfConfig {
    fn default() -> Self {
        Self {
            queue_capacity: 512,
            reconnect_delay_ms: 1_000,
            socket_buffer_kb: 1024,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AppConfig {
    pub ingest: IngestConfig,
    pub kick: TargetConfig,
    pub youtube: TargetConfig,
    pub perf: PerfConfig,
}

impl Default for AppConfig {
    fn default() -> Self {
        Self {
            ingest: IngestConfig::default(),
            kick: TargetConfig::kick_default(),
            youtube: TargetConfig::youtube_default(),
            perf: PerfConfig::default(),
        }
    }
}

impl AppConfig {
    /// Local RTMP Server URL to paste into OBS -> Settings -> Stream -> Server.
    pub fn obs_server_url(&self) -> String {
        let raw = self.ingest.bind_addr.trim();
        let host = match raw {
            "" | "0.0.0.0" => "127.0.0.1".to_owned(),
            "::" => "[::1]".to_owned(),
            h if h.contains(':') && !h.starts_with('[') => format!("[{h}]"),
            h => h.to_owned(),
        };
        let app = self.ingest.app_name.trim().trim_matches('/');
        format!("rtmp://{host}:{}/{app}", self.ingest.port)
    }

    pub fn config_path() -> Option<PathBuf> {
        ProjectDirs::from("dev", "relaybit", "Relaybit")
            .map(|dirs| dirs.config_dir().join("config.json"))
    }

    pub fn load_or_create() -> Self {
        let Some(path) = Self::config_path() else {
            return Self::default();
        };
        match fs::read_to_string(&path) {
            Ok(raw) => match serde_json::from_str::<AppConfig>(&raw) {
                Ok(mut cfg) => {
                    if cfg.ingest.stream_key.trim().is_empty() {
                        cfg.ingest.stream_key = generate_stream_key();
                    }
                    if cfg.ingest.app_name.trim().is_empty() {
                        cfg.ingest.app_name = "live".to_owned();
                    }
                    cfg.perf.queue_capacity = cfg.perf.queue_capacity.clamp(64, 8192);
                    cfg.perf.socket_buffer_kb = cfg.perf.socket_buffer_kb.clamp(64, 16384);
                    cfg.perf.reconnect_delay_ms = cfg.perf.reconnect_delay_ms.clamp(250, 30_000);
                    return cfg;
                }
                Err(_) => {
                    // Keep the unreadable file (it holds the user's stream keys) as a
                    // backup instead of silently overwriting it with defaults.
                    let backup = path.with_extension("json.bak");
                    let _ = fs::rename(&path, &backup);
                }
            },
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                // Unreadable for another reason (permissions, I/O): use defaults in
                // memory only so we never clobber the existing file.
                return Self::default();
            }
            Err(_) => {}
        }
        let cfg = Self::default();
        let _ = cfg.save();
        cfg
    }

    pub fn save(&self) -> Result<PathBuf, String> {
        let path = Self::config_path()
            .ok_or_else(|| "Unable to determine OS config directory".to_owned())?;
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|e| format!("Create config dir failed: {e}"))?;
        }
        let json = serde_json::to_string_pretty(self)
            .map_err(|e| format!("Serialize config failed: {e}"))?;

        // Write to a sibling temp file, then rename over the target so a crash or
        // power loss can never leave a truncated config behind.
        let tmp_path = path.with_extension("json.tmp");
        fs::write(&tmp_path, &json).map_err(|e| format!("Write config failed: {e}"))?;

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o600));
        }

        fs::rename(&tmp_path, &path).map_err(|e| {
            let _ = fs::remove_file(&tmp_path);
            format!("Replace config failed: {e}")
        })?;

        Ok(path)
    }
}

/// Cryptographically random local stream key for OBS ingest.
pub fn generate_stream_key() -> String {
    let mut bytes = [0u8; 12];
    OsRng.fill_bytes(&mut bytes);
    let mut hex = String::with_capacity(6 + bytes.len() * 2);
    hex.push_str("relay_");
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{b:02x}");
    }
    hex
}

/// Parsed RTMP or RTMPS destination endpoint.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedRtmpUrl {
    pub use_tls: bool,
    pub host: String,
    pub port: u16,
    pub app: String,
    pub tc_url: String,
}

impl ParsedRtmpUrl {
    pub fn parse(raw: &str) -> Result<Self, String> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err("Server URL is empty".to_owned());
        }
        let parsed = Url::parse(trimmed).map_err(|e| format!("Invalid URL: {e}"))?;
        let (use_tls, default_port) = match parsed.scheme() {
            "rtmp" => (false, 1935u16),
            "rtmps" => (true, 443u16),
            other => {
                return Err(format!(
                    "Unsupported scheme '{other}' (expected rtmp:// or rtmps://)"
                ));
            }
        };
        let host = parsed
            .host_str()
            .filter(|h| !h.is_empty())
            .ok_or_else(|| "Server URL is missing a hostname".to_owned())?
            .to_owned();
        let port = parsed.port().unwrap_or(default_port);

        let mut app = parsed.path().trim_matches('/').to_owned();
        if let Some(q) = parsed.query()
            && !q.is_empty()
        {
            app.push('?');
            app.push_str(q);
        }
        if app.is_empty() {
            return Err(
                "Server URL must include an RTMP application path (e.g. /app or /live2)".to_owned(),
            );
        }

        let scheme = if use_tls { "rtmps" } else { "rtmp" };
        let tc_url = if port == default_port {
            format!("{scheme}://{host}/{app}")
        } else {
            format!("{scheme}://{host}:{port}/{app}")
        };

        Ok(Self {
            use_tls,
            host,
            port,
            app,
            tc_url,
        })
    }

    pub fn socket_addr(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_kick_rtmps_with_trailing_slash() {
        let p =
            ParsedRtmpUrl::parse("rtmps://fa723fc1b171.global-contribute.live-video.net:443/app/")
                .unwrap();
        assert!(p.use_tls);
        assert_eq!(p.host, "fa723fc1b171.global-contribute.live-video.net");
        assert_eq!(p.port, 443);
        assert_eq!(p.app, "app");
        assert_eq!(
            p.tc_url,
            "rtmps://fa723fc1b171.global-contribute.live-video.net/app"
        );
    }

    #[test]
    fn parses_youtube_rtmp_and_rtmps() {
        let plain = ParsedRtmpUrl::parse(DEFAULT_YOUTUBE_RTMP_URL).unwrap();
        assert!(!plain.use_tls);
        assert_eq!(plain.port, 1935);
        assert_eq!(plain.app, "live2");

        let tls = ParsedRtmpUrl::parse(DEFAULT_YOUTUBE_RTMPS_URL).unwrap();
        assert!(tls.use_tls);
        assert_eq!(tls.port, 443);
        assert_eq!(tls.app, "live2");
    }

    #[test]
    fn rejects_invalid_scheme() {
        assert!(ParsedRtmpUrl::parse("https://example.com/live").is_err());
    }

    #[test]
    fn generates_unique_keys() {
        let a = generate_stream_key();
        let b = generate_stream_key();
        assert!(a.starts_with("relay_"));
        assert_eq!(a.len(), 30);
        assert_ne!(a, b);
    }

    #[test]
    fn obs_server_url_brackets_ipv6_bind_addresses() {
        let mut cfg = AppConfig::default();
        cfg.ingest.bind_addr = "::1".to_owned();
        assert_eq!(cfg.obs_server_url(), "rtmp://[::1]:1935/live");

        cfg.ingest.bind_addr = "::".to_owned();
        assert_eq!(cfg.obs_server_url(), "rtmp://[::1]:1935/live");

        cfg.ingest.bind_addr = "0.0.0.0".to_owned();
        assert_eq!(cfg.obs_server_url(), "rtmp://127.0.0.1:1935/live");
    }

    #[test]
    fn missing_fields_in_existing_config_fall_back_to_defaults() {
        let raw = r#"{
            "ingest": {
                "bind_addr": "127.0.0.1",
                "port": 1935,
                "app_name": "live",
                "stream_key": "relay_existing"
            },
            "kick": { "server_url": "rtmp://kick.example/app", "stream_key": "k" },
            "youtube": { "enabled": true, "server_url": "rtmp://yt.example/live2", "stream_key": "y" }
        }"#;
        let cfg: AppConfig = serde_json::from_str(raw).unwrap();
        assert_eq!(cfg.ingest.stream_key, "relay_existing");
        assert!(cfg.ingest.auto_start, "missing auto_start defaults to true");
        assert!(cfg.kick.enabled, "missing enabled defaults to true");
        assert_eq!(cfg.perf.queue_capacity, 512);
    }
}
