# Dashboard design system

This system is for the React dashboard in `frontend/`. It keeps the data visible first and uses glass as a restrained navigation/material treatment. Existing user actions, routes, API contracts, and data meaning remain unchanged.

## Tokens

The default theme is dark. The existing light theme remains available from the theme control.

```css
:root {
  color-scheme: dark;
  --canvas: #0b111b;
  --surface: #111b29;
  --surface-raised: #172437;
  --surface-inset: #0d1623;
  --glass: rgb(20 31 47 / 92%);
  --glass-edge: rgb(226 237 255 / 13%);
  --border: rgb(226 237 255 / 12%);
  --text-primary: #edf3fb;
  --text-secondary: #b5c2d4;
  --text-muted: #9aaac0;
  --accent: #91b8ff;
  --accent-strong: #72a1fa;
  --success: #65d5a5;
  --warning: #f0c16f;
  --danger: #ff9099;
  --info: #80c9f5;
  --focus-ring: #9fc0ff;
  --shadow-panel: 0 18px 48px rgb(0 0 0 / 22%);
  --font-ui: -apple-system, BlinkMacSystemFont, "SF Pro Text", "Segoe UI", sans-serif;
  --font-display: -apple-system, BlinkMacSystemFont, "SF Pro Display", "Segoe UI", sans-serif;
  --font-mono: ui-monospace, "SF Mono", Menlo, Consolas, monospace;
  --text-xs: 0.75rem;
  --text-sm: 0.8125rem;
  --text-md: 0.9375rem;
  --text-lg: 1.125rem;
  --text-xl: 1.375rem;
  --text-display: clamp(1.75rem, 2.4vw, 2.25rem);
  --space-1: 0.25rem;
  --space-2: 0.5rem;
  --space-3: 0.75rem;
  --space-4: 1rem;
  --space-5: 1.25rem;
  --space-6: 1.5rem;
  --space-8: 2rem;
  --radius-sm: 0.5rem;
  --radius-md: 0.75rem;
  --radius-lg: 1rem;
  --radius-xl: 1.375rem;
}

:root[data-theme="light"] {
  color-scheme: light;
  --canvas: #f1f5fa;
  --surface: #f8faff;
  --surface-raised: #ffffff;
  --surface-inset: #eaf0f8;
  --glass: rgb(249 252 255 / 94%);
  --glass-edge: rgb(255 255 255 / 92%);
  --border: #d8e1ed;
  --text-primary: #17253b;
  --text-secondary: #40516a;
  --text-muted: #52627a;
  --accent: #356fd3;
  --accent-strong: #245fc8;
  --success: #14764f;
  --warning: #825400;
  --danger: #a52c3c;
  --info: #126a99;
  --focus-ring: #245fc8;
  --shadow-panel: 0 14px 38px rgb(34 52 78 / 10%);
}
```

The palette is intentionally cool and nearly neutral. Accent colours label interactions and semantic state; they are not general-purpose decoration. Numeric readouts use tabular figures so counts and rates align.

## Material and elevation

- Put the strongest translucency and blur on the sidebar, top bar, command palette, and temporary overlays.
- Content panels use the dark/light `--glass` fill, a 1 px edge, and a restrained shadow. Keep table and record scrolling regions opaque and blur-free.
- Add a gradient edge highlight only on the outer panel edge; avoid gradients behind data text and charts.
- At unsupported `backdrop-filter`, retain the `--surface` solid fill. Under `prefers-reduced-transparency`, use an opaque surface and remove blur.
- Avoid nested filters and full-page filtered layers. At narrow widths, remove panel blur to reduce compositing cost.

## Component inventory and states

| Component | Default treatment | Required states |
|---|---|---|
| Navigation/sidebar | Dark material, clear section hierarchy, active item uses accent edge and label | Hover, active, keyboard focus, collapsed/narrow |
| Panel/card | Shared radius, surface, edge, and spacing tokens | Loading skeleton, empty explanation, error with recovery hint |
| KPI | Label, large tabular value, supporting context; no decorative value that looks like data | Loading placeholder, zero/empty, unavailable/error |
| Status | Icon + readable label + semantic colour | Queued, running, succeeded, partial, failed, unknown |
| Progress | Track and value plus accessible text percentage | Indeterminate, determinate, complete, failed |
| Table row | Stable column alignment, strong header/value contrast, restrained separators | Hover, selected, focus, empty, loading, overflow |
| Select/filter | Persistent label, minimum 40 px control height, visible focus | Hover, focus, disabled, loading, invalid |
| Button | Primary for the next workflow action, secondary for adjacent actions | Hover, active, focus, disabled, loading |
| Log panel | Monospace content on inset solid surface; wrap or horizontally scroll long tokens | Loading, empty, error, long-line overflow |
| Chart wrapper | Solid-enough surface, labeled axes/units, concise text summary | Loading, empty, error, keyboard/tooltip state |
| Record preview | Preserve modality-specific viewer and current controls | Loading, no preview, unavailable source, load error |

Status must never depend on colour alone. Chart regions need a visible title and a text summary or accessible description. Icon-only actions require an accessible name. Focus indicators remain visible in both themes.

## Accessibility and responsive rules

- Body copy is 15 px by default, control/table text is at least 13 px, helper text is at least 12 px, and labels use sentence case where they are not fixed data codes.
- Verify text contrast at the darkest and lightest composited panel background. Use an opaque fallback where a translucent background cannot preserve the required contrast.
- Use `:focus-visible` on all interactive controls. Use `aria-live="polite"` for asynchronous run and refresh notices; use `role="status"` or `role="alert"` for state changes as appropriate.
- Honor `prefers-reduced-motion` and `prefers-reduced-transparency`.
- At 1440 px, retain the full navigation and two-column analytical layout. At 1024 px, reduce grid columns and preserve readable panel widths. At 390 px, stack content, keep controls full width, allow table-local horizontal scrolling, and retain clear labels.

## Contrast spot check

Using the WCAG relative-luminance contrast formula, the dark theme's primary, secondary, muted, and accent text tokens against the `#111b29` content surface measure 15.52:1, 10.33:1, 7.94:1, and 8.66:1 respectively. The light theme's primary, secondary, and muted text against `#f8faff` measure 14.74:1, 7.37:1, and 4.76:1. These are token-level checks; chart palettes and every legacy status combination still need browser-based contrast review against their rendered surfaces.
