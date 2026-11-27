#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use serde::Serialize;
use std::env;

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct AppearanceCapabilities {
    session_type: String,
    desktop: String,
    compositor: Option<String>,
    window_transparency: bool,
    blur_behind_window: bool,
}

fn x11_compositor(display: Option<&str>) -> bool {
    let Some(display) = display else { return false };
    let screen = display.rsplit_once('.').map_or("0", |(_, screen)| screen);
    let atom = format!("_NET_WM_CM_S{screen}");
    std::process::Command::new("xprop")
        .args(["-root", "-notype", &atom])
        .output()
        .is_ok_and(|output| {
            output.status.success()
                && String::from_utf8_lossy(&output.stdout).contains("window id #")
        })
}

fn detect_appearance_capabilities(
    session_type: Option<&str>,
    desktop: Option<&str>,
    display: Option<&str>,
) -> AppearanceCapabilities {
    let session = session_type.unwrap_or("unknown").to_ascii_lowercase();
    let desktop = desktop.unwrap_or("unknown").to_string();
    let compositor = match session.as_str() {
        "wayland" => Some("Wayland compositor".to_string()),
        "x11" if x11_compositor(display) => Some("X11 compositor".to_string()),
        _ => None,
    };
    AppearanceCapabilities {
        session_type: session,
        desktop,
        compositor,
        // The product keeps the desktop window opaque. Frost is rendered only
        // inside the WebView so desktop wallpaper never shows through.
        window_transparency: false,
        // CSS backdrop-filter blurs only inside the WebView. No supported
        // compositor blur protocol is bound to this GTK window yet.
        blur_behind_window: false,
    }
}

#[tauri::command]
fn appearance_capabilities() -> AppearanceCapabilities {
    let result = detect_appearance_capabilities(
        env::var("XDG_SESSION_TYPE").ok().as_deref(),
        env::var("XDG_CURRENT_DESKTOP").ok().as_deref(),
        env::var("DISPLAY").ok().as_deref(),
    );
    eprintln!(
        "Appearance: session={}, desktop={}, compositor={}, transparency={}, blur-behind={}",
        result.session_type,
        result.desktop,
        result.compositor.as_deref().unwrap_or("none detected"),
        result.window_transparency,
        result.blur_behind_window,
    );
    result
}

fn main() {
    tauri::Builder::default()
        .invoke_handler(tauri::generate_handler![appearance_capabilities])
        .run(tauri::generate_context!())
        .expect("failed to run Multimodal Biomedical Pipeline");
}

#[cfg(test)]
mod tests {
    use super::detect_appearance_capabilities;

    #[test]
    fn wayland_keeps_window_opaque_and_does_not_enable_compositor_blur() {
        let caps = detect_appearance_capabilities(Some("wayland"), Some("GNOME"), None);
        assert!(!caps.window_transparency);
        assert!(!caps.blur_behind_window);
    }

    #[test]
    fn unknown_session_uses_safe_opaque_fallback() {
        let caps = detect_appearance_capabilities(None, None, None);
        assert!(!caps.window_transparency);
        assert!(!caps.blur_behind_window);
    }
}
