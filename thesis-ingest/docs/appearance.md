# Desktop appearance and Linux compositor support

The dashboard has a Tauri 2 shell with native window decorations and an opaque window background. Frosted glass is limited to panels inside the app: their translucent fills and CSS `backdrop-filter` soften the app canvas behind them. Desktop wallpaper never shows through the window. CSS `backdrop-filter` only blurs content inside the webview.

## Runtime behavior

- At launch, the Rust shell reports `XDG_SESSION_TYPE`, `XDG_CURRENT_DESKTOP`, and the detected compositor class. Window transparency remains disabled on every session.
- The dashboard stores Frosted/Solid mode and Reduce transparency in browser local storage. Frosted uses translucent panels over the opaque app canvas; Solid and Reduce transparency use opaque panels and disable blur.
- The **Blur behind window** control appears only if a compositor blur integration is detected. The current GTK window does not bind an app-controlled KDE/Wayland blur protocol, so this control is hidden. A compositor may still blur translucent windows through its own configuration.
- Native window decorations stay enabled; the desktop environment supplies the title bar and resize controls.

## Compositor support matrix

| Session / compositor | Window background | In-app panel frost | Notes |
| --- | --- | --- | --- |
| KDE Plasma on X11 or Wayland | Opaque | Yes | Window opacity does not depend on KWin or compositor settings. |
| GNOME / Mutter | Opaque | Yes | Panel blur is rendered inside the webview. |
| Hyprland | Opaque | Yes | No compositor-specific blur configuration is needed. |
| Sway | Opaque | Yes | Panel frost uses webview CSS only. |
| X11 without a compositing manager | Opaque | Yes when WebKitGTK supports `backdrop-filter` | Panels fall back to translucent solid fills if the filter is unavailable. |
| Unknown session | Opaque | Yes when WebKitGTK supports `backdrop-filter` | Safe opaque window background. |

## Appearance controls

- **Frosted** keeps the window background opaque and uses layered translucent, blurred panels inside the app.
- **Solid** uses opaque panel fills for environments where transparency is unsupported or undesired.
- **Reduce transparency** disables blur and uses opaque themed surfaces for readability and motion/performance preferences.

The panel fills retain text contrast over bright and dark backgrounds; native shadows and background blur are not relied on to distinguish text. WebKitGTK and GPU drivers can vary in their handling of CSS filters and transparent windows. NVIDIA systems can have WebKitGTK blank-window or resize issues; no performance-affecting graphics workaround is enabled automatically.

## Verification limits

This workspace is running in a Wayland GNOME environment. The Tauri shell was not launched here on KDE, Hyprland, Sway, X11, or an NVIDIA GPU. Validate panel blur, resize, maximize, HiDPI, and performance on the target Linux desktop before distributing packages.
