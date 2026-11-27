# Desktop appearance and Linux compositor support

The dashboard has a Tauri 2 shell with native window decorations. Its webview uses CSS glass panels; the Tauri window is transparent so desktop compositors can show the wallpaper through the webview. The app never assumes compositor blur is available. CSS `backdrop-filter` only blurs other content inside the webview.

## Runtime behavior

- At launch, the Rust shell reports `XDG_SESSION_TYPE`, `XDG_CURRENT_DESKTOP`, the detected compositor class, and whether window translucency is safe.
- Wayland is treated as alpha-composited. On X11, translucency is enabled only when `xprop` can find the screen's `_NET_WM_CM_Sn` compositing selection. Missing `xprop`, no `DISPLAY`, or no selection uses the opaque fallback.
- The dashboard stores Frosted/Solid mode, window tint, and Reduce transparency in browser local storage. Solid mode and Reduce transparency disable the translucent panels and blur.
- The **Blur behind window** control appears only if a compositor blur integration is detected. The current GTK window does not bind an app-controlled KDE/Wayland blur protocol, so this control is hidden. A compositor may still blur translucent windows through its own configuration.
- Native window decorations stay enabled; the desktop environment supplies the title bar and resize controls.

## Compositor support matrix

| Session / compositor | Window translucency | Blur behind window | Notes |
| --- | --- | --- | --- |
| KDE Plasma on X11 | Yes when `xprop` detects the X11 compositing manager | Not controlled by the app | KWin may apply its own blur rules to translucent windows. |
| KDE Plasma on Wayland | Yes | Not controlled by the app | No KDE Wayland blur protocol is bound by this app. |
| GNOME / Mutter | Yes on Wayland; X11 requires a detected compositor | Not provided by the app | GNOME does not expose an app-level blur-behind integration here. |
| Hyprland | Yes on Wayland | Not controlled by the app | Configure blur for translucent windows in the compositor; see [Hyprland decoration and blur options](https://wiki.hypr.land/Configuring/Variables/#decoration). |
| Sway | Yes on Wayland | Not controlled by the app | Sway itself does not provide a blur effect; compatible forks may. See [Sway configuration](https://man.archlinux.org/man/sway.5). |
| X11 without a compositing manager | No; app uses a solid background | No | Transparent pixels can render black without a compositor. |
| Unknown session | No; app uses a solid background | No | Safe opaque fallback. |

## Appearance controls

- **Frosted** uses a lightly tinted transparent webview with layered translucent panels.
- **Solid** uses opaque panel fills for environments where transparency is unsupported or undesired.
- **Window tint** adjusts the in-webview color wash while preserving the compositor-visible wallpaper.
- **Reduce transparency** disables blur and uses opaque themed surfaces for readability and motion/performance preferences.

The panel fills retain text contrast over bright and dark backgrounds; native shadows and background blur are not relied on to distinguish text. WebKitGTK and GPU drivers can vary in their handling of CSS filters and transparent windows. NVIDIA systems can have WebKitGTK blank-window or resize issues; no performance-affecting graphics workaround is enabled automatically.

## Verification limits

This workspace is running in a Wayland GNOME environment. The Tauri shell was not launched here against light/dark wallpapers, KDE, Hyprland, Sway, X11 with and without a compositor, or an NVIDIA GPU. Validate transparency, resize, maximize, HiDPI, and performance on the target Linux desktop before distributing packages.
