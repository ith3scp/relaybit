//! Relaybit: high-performance local OBS RTMP ingest -> Kick (RTMPS) & YouTube (RTMP/RTMPS)
//! multi-stream relay built in Rust with the native GPU-rendered Rune UI framework.

// Hide the console window on Windows in release builds: the app is pure GUI there. Debug
// builds keep the console so Rune's headless tooling (`--snap`, `--tree`) and perf notes
// still print.
#![cfg_attr(
    all(target_os = "windows", not(debug_assertions)),
    windows_subsystem = "windows"
)]
#![forbid(unsafe_code)]

mod config;
mod relay;
mod tray;
mod ui;

use rune::{App, AppSpec, ColorScheme, Titlebar};

use crate::config::AppConfig;
use crate::tray::TrayAction;
use crate::ui::{Tab, UiState};

fn main() {
    rune::prewarm_gpu();
    rune::set_app_id("dev.relaybit.app");

    // Windows: windows, the taskbar and Alt+Tab take the executable's own icon resource
    // (embedded by build.rs) instead of decoding pixels at launch.
    #[cfg(target_os = "windows")]
    rune::set_app_icon_resource(1);

    // 9:16 portrait control surface (432x768 default, 360x640 minimum).
    let spec = AppSpec::<UiState> {
        scenes: &[
            ("default", |_| {}),
            ("live", |s| s.apply_live_preview_scene()),
            ("config", |s| s.tab = Tab::Config),
            ("logs", |s| s.apply_logs_preview_scene()),
        ],
        min_size: Some((360.0, 640.0)),
        ..AppSpec::new("Relaybit", (432.0, 768.0), UiState::default, ui::view)
    };

    let app = App::new(spec)
        .titlebar(Titlebar::new(48.0).controls(false))
        .color_scheme(ColorScheme::System)
        // Liquid Glass: transparent window over the OS Acrylic backdrop (Windows 11 22H2+;
        // other platforms draw the translucent fallback fills). The view reads
        // cx.window_backdrop() and goes translucent only when the material is live.
        .window_options(rune::WindowOptions {
            transparent: true,
            ..Default::default()
        })
        .window_backdrop(rune::WindowBackdrop::Acrylic);
    let handle = app.handle();
    let ready_handle = handle.clone();
    let initial_config = AppConfig::load_or_create();
    let mut engine_config = Some(initial_config.clone());

    // The tray runs on its own thread; route its picks through the app handle.
    let tray_show = handle.clone();
    let tray_quit = handle.clone();
    let _tray = tray::spawn(
        include_bytes!("../assets/icon-256.png"),
        move |action| match action {
            TrayAction::Show => tray_show.open(),
            TrayAction::Quit => tray_quit.quit(),
        },
    );
    // Closing the window only hides it when the tray exists to bring it back. If the
    // tray is unavailable, closing must exit normally instead of stranding a hidden app.
    let app = if _tray.is_some() {
        app.keep_running()
    } else {
        app
    };

    app.init(move || UiState::new(initial_config, None))
        .on_ready(move |_| {
            let Some(cfg) = engine_config.take() else {
                return;
            };
            let ui_handle = ready_handle.clone();
            let engine_tx = relay::spawn_engine(cfg, move |snap| {
                ui_handle.update(move |state, _| {
                    state.apply_snapshot(snap);
                });
            });
            ready_handle.update(move |state, tx| {
                state.engine_tx = Some(engine_tx);
                tx.instant();
            });
        })
        // With keep_running, closing the window (button or Alt+F4) only hides it: the app
        // and the relay keep running and the tray icon offers Show and Quit. The tray's
        // Quit is the real exit.
        .on_quit(|state, _| {
            if let Some(tx) = &state.engine_tx {
                let _ = tx.send(crate::relay::EngineCommand::Shutdown);
            }
        })
        .run();
}

#[cfg(test)]
mod tests {
    use super::*;
    use rune::{Env, Runtime};

    const WINDOW_SIZE: (f32, f32) = (432.0, 768.0);

    fn click(rt: &mut Runtime<UiState>, key: &str) {
        let (x, y) = rt
            .find(key)
            .unwrap_or_else(|| panic!("{key} should be on screen"));
        rt.pointer_down(x, y);
        rt.pointer_up(x, y);
        rt.frame(0.0);
    }

    #[test]
    fn headless_ui_renders_dashboard_and_switches_to_config() {
        let env = Env::new(true, 1.0);
        let mut rt = Runtime::new(UiState::default(), ui::view, WINDOW_SIZE, env);
        rt.frame(0.0);

        assert!(rt.find("titlebar").is_some());
        assert!(rt.find("ingest-hero-card").is_some());
        assert!(rt.find("obs-ingest-card").is_some());
        assert!(rt.find("card-kick").is_some());
        assert!(rt.find("card-youtube").is_some());

        click(&mut rt, "goto-config-btn");

        assert_eq!(rt.state.tab, Tab::Config);
        assert!(rt.find("config-kick").is_some());
        assert!(rt.find("config-youtube").is_some());
    }

    #[test]
    fn obs_connection_card_collapses_and_regenerates_local_key() {
        let env = Env::new(true, 1.0);
        let mut rt = Runtime::new(UiState::default(), ui::view, WINDOW_SIZE, env);
        rt.frame(0.0);

        // The single merged OBS section starts open while idle: steps, URL and key are
        // all in one place, with no separate wizard block duplicating the URL.
        assert!(rt.state.obs_setup_open);
        assert!(rt.find("obs-ingest-card/trigger").is_some());
        assert!(rt.find("obs-url-input").is_some());
        assert!(rt.find("regen-local-key").is_some());

        click(&mut rt, "obs-ingest-card/trigger");
        assert!(!rt.state.obs_setup_open);
        assert!(rt.find("obs-url-input").is_none());
        assert!(rt.find("regen-local-key").is_none());

        click(&mut rt, "obs-ingest-card/trigger");
        assert!(rt.state.obs_setup_open);
        assert!(rt.find("regen-local-key").is_some());

        let before = rt.state.config.ingest.stream_key.clone();
        click(&mut rt, "regen-local-key");

        assert_ne!(before, rt.state.config.ingest.stream_key);
        assert_eq!(
            rt.state.local_key_edit.text,
            rt.state.config.ingest.stream_key
        );
    }

    #[test]
    fn obs_connection_section_folds_while_live_and_reopens_when_it_ends() {
        let env = Env::new(true, 1.0);
        let mut rt = Runtime::new(UiState::default(), ui::view, WINDOW_SIZE, env);
        rt.frame(0.0);
        assert!(rt.state.obs_setup_open);

        let mut snap = crate::relay::RelaySnapshot::from_config(&rt.state.config);
        snap.ingest.status = crate::relay::IngestStatus::Live {
            peer: "127.0.0.1:54128".to_owned(),
        };
        rt.state.apply_snapshot(snap);
        rt.invalidate();
        rt.frame(0.0);
        assert!(
            !rt.state.obs_setup_open,
            "going live folds the details away"
        );
        assert!(rt.find("obs-url-input").is_none());
        assert!(rt.find("obs-ingest-card/trigger").is_some());

        // While live, the user can still reopen it manually; the next tick must not
        // fight that choice because the live flag did not change.
        click(&mut rt, "obs-ingest-card/trigger");
        assert!(rt.state.obs_setup_open);
        let mut live_again = crate::relay::RelaySnapshot::from_config(&rt.state.config);
        live_again.ingest.status = crate::relay::IngestStatus::Live {
            peer: "127.0.0.1:54128".to_owned(),
        };
        rt.state.apply_snapshot(live_again);
        assert!(rt.state.obs_setup_open);

        // Ending the stream brings the details back.
        let stopped = crate::relay::RelaySnapshot::from_config(&rt.state.config);
        rt.state.apply_snapshot(stopped);
        rt.invalidate();
        rt.frame(0.0);
        assert!(rt.state.obs_setup_open);
        assert!(rt.find("obs-url-input").is_some());
    }

    #[test]
    fn advanced_section_stays_folded_until_clicked() {
        let env = Env::new(true, 1.0);
        let mut rt = Runtime::new(UiState::default(), ui::view, WINDOW_SIZE, env);
        rt.frame(0.0);
        click(&mut rt, "goto-config-btn");

        // A default install should not see the relay tuning fields.
        assert!(!rt.state.advanced_open);
        assert!(rt.find("config-advanced/trigger").is_some());
        assert!(rt.find("save-config-btn").is_some());

        click(&mut rt, "config-advanced/trigger");
        assert!(rt.state.advanced_open);

        click(&mut rt, "config-advanced/trigger");
        assert!(!rt.state.advanced_open);
    }

    #[test]
    fn integration_cards_collapse_and_the_enabled_switch_keeps_working() {
        let env = Env::new(true, 1.0);
        let mut rt = Runtime::new(UiState::default(), ui::view, WINDOW_SIZE, env);
        rt.frame(0.0);
        click(&mut rt, "goto-config-btn");

        // Both integrations start expanded; the header trigger folds the details away. With a
        // trailing switch present, the kit keys the header row, so the trigger is reached by
        // its keyed path under the collapsible rather than a bare suffix.
        assert!(rt.state.kick_open && rt.state.youtube_open);
        click(&mut rt, "kick-details/header/trigger");
        assert!(!rt.state.kick_open);
        assert!(rt.find("kick-url-input").is_none());
        click(&mut rt, "kick-details/header/trigger");
        assert!(rt.state.kick_open);
        assert!(rt.find("kick-url-input").is_some());

        // The Enabled switch sits outside the trigger, so flipping it must not fold the card.
        click(&mut rt, "kick-enabled-switch");
        assert!(!rt.state.kick_enabled_draft);
        assert!(rt.state.kick_open);
        assert!(rt.find("kick-url-input").is_some());

        click(&mut rt, "yt-details/header/trigger");
        assert!(!rt.state.youtube_open);
        assert!(rt.find("yt-url-input").is_none());
    }

    #[test]
    fn unsaved_enabled_draft_survives_tab_switch() {
        let env = Env::new(true, 1.0);
        let mut rt = Runtime::new(UiState::default(), ui::view, WINDOW_SIZE, env);
        rt.frame(0.0);
        click(&mut rt, "goto-config-btn");

        click(&mut rt, "kick-enabled-switch");
        assert!(!rt.state.kick_enabled_draft);
        assert!(
            rt.state.kick_enabled,
            "live toggle is not changed by a draft"
        );

        // Peek at the Live tab and come back: the unsaved draft must still be there.
        click(&mut rt, "nav-tabs/segment0");
        rt.frame(0.0);
        click(&mut rt, "nav-tabs/segment1");
        rt.frame(0.0);
        assert!(!rt.state.kick_enabled_draft);
        assert!(rt.state.kick_enabled);
    }

    #[test]
    fn youtube_protocol_picker_rewrites_the_server_url() {
        let env = Env::new(true, 1.0);
        let mut rt = Runtime::new(UiState::default(), ui::view, WINDOW_SIZE, env);
        rt.frame(0.0);
        click(&mut rt, "goto-config-btn");

        // The picker's segments are keyed inside it, so each is reached by its keyed path.
        click(&mut rt, "yt-protocol/segment1");
        assert_eq!(
            rt.state.yt_url_edit.text.trim(),
            config::DEFAULT_YOUTUBE_RTMPS_URL
        );

        click(&mut rt, "yt-protocol/segment0");
        assert_eq!(
            rt.state.yt_url_edit.text.trim(),
            config::DEFAULT_YOUTUBE_RTMP_URL
        );
    }

    #[test]
    fn headless_ui_fits_minimum_9_16_window() {
        let env = Env::new(true, 1.0);
        let mut rt = Runtime::new(UiState::default(), ui::view, (360.0, 640.0), env);
        rt.frame(0.0);

        assert!(rt.find("ingest-hero-card").is_some());
        assert!(rt.find("obs-ingest-card").is_some());
        assert!(rt.find("card-kick").is_some());
        assert!(rt.find("card-youtube").is_some());

        click(&mut rt, "nav-tabs/segment2");
        assert_eq!(rt.state.tab, Tab::Logs);
        assert!(rt.find("logs-pane").is_some());
    }

    #[test]
    fn traffic_lights_act_as_the_window_caption_controls() {
        let env = Env::new(true, 1.0);
        let mut rt = Runtime::new(UiState::default(), ui::view, WINDOW_SIZE, env);
        rt.frame(0.0);

        // The three macOS dots sit in the titlebar, before any press.
        for key in ["traffic-close", "traffic-minimize", "traffic-zoom"] {
            assert!(rt.find(key).is_some(), "{key} should be on screen");
        }

        // Close routes through the app's close hook like the native button would.
        click(&mut rt, "traffic-close");
        assert_eq!(rt.shell_request, Some(rune::Shell::Close));

        // Zoom asks the shell to maximize; headless has no OS, so the test plays its part
        // (Runtime::set_maximized) and the state reads back through Tx as on desktop.
        click(&mut rt, "traffic-zoom");
        rt.set_maximized(true);
        rt.frame(0.0);
        rt.update(|_, tx| assert!(tx.window_maximized(), "zoom should maximize the window"));
    }

    #[test]
    fn traffic_light_glyphs_show_only_while_hovered() {
        let env = Env::new(true, 1.0);
        let mut rt = Runtime::new(UiState::default(), ui::view, WINDOW_SIZE, env);
        rt.frame(0.0);

        let (x, y) = rt.find("traffic-close").unwrap();
        rt.pointer_move(x, y);
        rt.frame(0.0);
        assert_eq!(rt.state.window_btn_hover, Some(ui::WindowButton::Close));

        rt.pointer_move(200.0, 300.0);
        rt.frame(0.0);
        assert_eq!(rt.state.window_btn_hover, None);
    }

    #[test]
    fn logs_filter_narrows_entries_by_severity() {
        let env = Env::new(true, 1.0);
        let mut rt = Runtime::new(UiState::default(), ui::view, WINDOW_SIZE, env);
        rt.update(|s, _| s.apply_logs_preview_scene());
        rt.frame(0.0);

        // Preview log has an info row (seq 1) and a warning row (seq 4).
        assert!(rt.find("log-1").is_some());
        assert!(rt.find("log-4").is_some());

        click(&mut rt, "log-filter/segment1");
        assert_eq!(rt.state.log_filter, ui::LogFilter::Warnings);
        assert!(rt.find("log-1").is_none(), "info rows hide under Warnings");
        assert!(rt.find("log-4").is_some(), "warning rows stay visible");

        click(&mut rt, "log-filter/segment2");
        assert_eq!(rt.state.log_filter, ui::LogFilter::Errors);
        assert!(rt.find("log-4").is_none(), "warnings hide under Errors");

        click(&mut rt, "log-filter/segment0");
        assert_eq!(rt.state.log_filter, ui::LogFilter::All);
        assert!(rt.find("log-1").is_some());
    }

    #[test]
    fn setup_form_tracks_unsaved_changes() {
        let env = Env::new(true, 1.0);
        let mut rt = Runtime::new(UiState::default(), ui::view, WINDOW_SIZE, env);
        rt.frame(0.0);
        click(&mut rt, "goto-config-btn");

        assert!(!ui::has_unsaved_changes(&rt.state));
        click(&mut rt, "kick-enabled-switch");
        assert!(ui::has_unsaved_changes(&rt.state));

        click(&mut rt, "reset-config-btn");
        assert!(!ui::has_unsaved_changes(&rt.state));

        click(&mut rt, "kick-enabled-switch");
        click(&mut rt, "save-config-btn");
        assert!(!ui::has_unsaved_changes(&rt.state));
    }
}
