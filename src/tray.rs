//! System tray icon: keeps Relaybit alive with the window closed. A left click reopens the
//! window; the right-click menu offers Show and Quit (Quit really exits, unlike closing).

use rune::{Tray, TrayEvent, TrayIcon, TrayItem, TraySpec};

/// The actions the tray handler forwards to the app.
pub enum TrayAction {
    Show,
    Quit,
}

/// Builds the tray with the app icon's PNG and routes picks through `on_action`, which runs
/// on the tray's own thread and must hand work back to the app.
pub fn spawn(
    icon_png: &'static [u8],
    on_action: impl Fn(TrayAction) + Send + Sync + 'static,
) -> Option<Tray> {
    let icon = match TrayIcon::from_png(icon_png) {
        Ok(icon) => icon,
        Err(err) => {
            eprintln!("tray: invalid icon png: {err}");
            return None;
        }
    };
    let spec = TraySpec::new("dev.relaybit.tray", "Relaybit", icon)
        .tooltip("Relaybit — streaming relay (running)")
        .menu(vec![
            TrayItem::action("show", "Show Relaybit"),
            TrayItem::Separator,
            TrayItem::action("quit", "Quit Relaybit"),
        ]);
    match Tray::new(spec, move |event| match event {
        // A left click on the icon: reopen the window.
        TrayEvent::Activate { .. } => on_action(TrayAction::Show),
        TrayEvent::Menu(id) => match id.as_str() {
            "show" => on_action(TrayAction::Show),
            "quit" => on_action(TrayAction::Quit),
            _ => {}
        },
        _ => {}
    }) {
        Ok(tray) => Some(tray),
        Err(err) => {
            eprintln!("tray: unavailable ({err}); closing the window exits");
            None
        }
    }
}
