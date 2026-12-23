//! Embeds the Windows icon resource so Explorer, the taskbar and Alt+Tab show Relaybit's
//! icon; the window itself loads the same resource through `rune::set_app_icon_resource`.
fn main() {
    if std::env::var_os("CARGO_CFG_TARGET_OS").as_deref() != Some(std::ffi::OsStr::new("windows")) {
        return;
    }
    let mut res = winresource::WindowsResource::new();
    // Resource ID 1: the app icon rune's `set_app_icon_resource(1)` loads for windows.
    res.set_icon_with_id("assets/icon.ico", "1");
    if let Err(err) = res.compile() {
        eprintln!("build.rs: embedding the icon failed: {err}");
        std::process::exit(1);
    }
}
