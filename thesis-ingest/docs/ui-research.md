# Dashboard UI research

## Scope and research limits

The dashboard source is `frontend/src/main.tsx` and `frontend/src/style.css`. The available MCP inventory did not expose Refero, Playwright, or Context7 tools; the local browser surface also reported that browser access is unavailable in this chat. I used public Refero Styles pages and official product/library documentation as fallbacks. I could not use Playwright or capture 1440 px screenshots, so these notes are grounded in accessible public documentation and style references rather than hands-on inspection of live product demos. No login-gated pages or assets were used.

## Phase 1 audit

The frontend is React + TypeScript + Vite with Lucide React and Recharts. The main app is concentrated in a very dense `main.tsx`; `style.css` contains the base theme followed by layers of later selectors and overrides. Existing tokens were mainly hard-coded colors, radii, spacing, and shadows rather than a semantic system. Views include Overview, pipeline monitoring and triggering, Airflow and catalog run history, failures/retries, Bronze record browsing and modality previews, Silver/Gold quality checks, processing runs, lineage, and Settings. Existing shared components include `App`, `DetailPage`, `QuickActions`, `Metric`, `StateIcon`, `PipelineGraph`, `DataTable`, `PreviewContent`, `OHIFPreview`, `SignalPreview`, `PlotlySignal`, `Setting`, and `ErrorBoundary`.

Top 10 weaknesses observed before implementation:

1. Initial load displayed zero-valued dashboard metrics before the first API response, which looked like real empty data.
2. Dark mode was opt-in despite the requested dark-first presentation.
3. Styling accumulated in appended CSS overrides, making shared component behavior difficult to reason about.
4. Most colors, borders, radii, and shadows were literal values with few reusable semantic tokens.
5. Blur was applied broadly to dense data panels, increasing visual noise and compositing cost.
6. Small labels and helper text were frequently below comfortable reading sizes.
7. Keyboard focus visibility and minimum hit area were inconsistent across controls.
8. Status text/icons had some accessible names, but live loading and connection-error announcements were inconsistent.
9. Responsive rules existed, but several screens had many overlapping breakpoints; 390 px usability was not visually testable in this environment.
10. There was no consistent skeleton for first load, and empty/error treatment varied between panels.

The implementation in this pass addresses the global theme, token, focus, hit-area, panel-material, and Overview loading concerns. It does not claim a full visual audit of every live state because browser automation was unavailable.

The Refero styles pages describe themselves as normalized measurements and interpreted recommendations. Treat their values as directional style references rather than official brand specifications.

## Refero dark style comparison

| Style | Colour | Type | Radius | Elevation |
|---|---|---|---|---|
| [Dimension](https://styles.refero.design/style/fbcf9cbb-7c6b-449d-862a-bce521a8ab1d) | `#0a0a0a` canvas, `#161616` panels, 10% white glass; bone `#ededed` text; restrained violet wash | DM Sans / Geist; 15 px base, medium-weight display | 10 px UI, 24 px cards, pill controls | Hairline edge and translucency; no shadow |
| [Basedash](https://styles.refero.design/style/77b723ca-9583-4349-9b5e-2ef8b4fde002) | Black canvas and `#050607` surfaces; white text; violet `#9984d8` and mint `#3fcb7f` reserved for data | Inter for UI, Alpha Lyrae display headline | 16 px cards, 6 px buttons | Near-black surface steps, no card shadow |
| [Index](https://styles.refero.design/style/7f8c0c07-86e9-4b7c-a042-a7563b169143) | Black / `#1c1c1c` surface, white text, annotation blue `#7089ba` | Raveo Variable with Geist Mono for technical labels | 20 px tiles, 6 px nav; pill tags/actions | Flat surfaces and 1 px dashed containment; no shadow or blur |
| [Raycast](https://styles.refero.design/style/3b6a17f0-3bdf-418c-a95e-0b89e5a8b2f8) | `#040506` canvas, `#07080a` panels; neutral text and restrained coral `#ff6363` | Inter UI, Geist Mono for code | Compact controls; 16 px feature cards | Fine edges and inset “key” highlight; translucent blurred navigation |
| [Retool](https://styles.refero.design/style/c45b115b-dcb5-446d-8952-85aef740f8e4) | `#151515` canvas, `#0e0e0e` recessed, `#242424` raised; warm text `#e9ebdf`; muted teal washes | Saans-style light headings, compact 12–14 px utility labels | Square or pill controls; no intermediate shape | Surface contrast and optional 1 px rim; no shadows |

### Direction for this dashboard

Use Dimension and Raycast as the material references for sparse translucent chrome over a soft, dark backdrop. Use Basedash's restrained separation between neutral UI and data colours, plus the density cues from Index and Retool. Keep data panels more opaque than the navigation layer: dense tables, chart labels, status details, and log text need stable contrast. Use violet/blue for the primary interactive accent; keep success, warning, failure, and information as distinct semantic colours with text or icons alongside colour. Do not adopt marketing-style hero art, decorative product imagery, giant display typography, dashed blueprint borders, or branded fonts from the references.

## Product references by view

Each entry records the public source, the view it informs, and the pattern to borrow. Documentation screenshots were not captured in this session, so image-level details are not claimed.

### Overview

1. [Grafana: create dashboards](https://grafana.com/docs/grafana/latest/visualizations/dashboards/build-dashboards/create-dashboard/) — **Overview.** Grouped rows/tabs, dashboard controls, and a content outline show a way to structure dense panels and filters.
2. [Grafana: redesigned Cloud homepage](https://grafana.com/whats-new/2026-10-30-redesigned-grafana-cloud-homepage/) — **Overview.** A recent-activity destination can sit alongside a broad account/workspace summary.
3. [AWS Glue: job run monitoring](https://docs.aws.amazon.com/glue/latest/dg/view-job-runs.html) — **Overview.** Summary tiles and status breakdowns are connected to a filterable run table; selecting a chart segment narrows the rows.
4. [Basedash style reference](https://styles.refero.design/style/77b723ca-9583-4349-9b5e-2ef8b4fde002) — **Overview.** Dark data surfaces keep violet and mint for chart/status roles, leaving the rest of the dashboard neutral.
5. [Dimension style reference](https://styles.refero.design/style/fbcf9cbb-7c6b-449d-862a-bce521a8ab1d) — **Overview.** A blurred translucent navigation layer is visually distinct from content surfaces; restrained glass and hairline edges suit the requested atmosphere.

### Airflow pipeline control

1. [Apache Airflow 3 UI overview](https://airflow.apache.org/docs/apache-airflow/stable/ui.html) — **Pipelines.** The UI separates overview, grid, graph, runs, tasks, and logs; run state is visible at both DAG and task level.
2. [Kestra: executions in the UI](https://kestra.io/docs/ui/executions) — **Pipelines.** A workflow topology links task states to task logs; logs can be filtered by level and viewed chronologically or by task.
3. [Dagster: webserver and UI](https://dagster.io/docs/guides/operate/webserver) — **Pipelines.** Run details pair a dependency graph with timing and logs, with a separate asset catalog/lineage path.
4. [Prefect 2: Flow Runs](https://prefect-284-docs.netlify.app/ui/flow-runs/) — **Pipelines.** Filters and drill-down separate run discovery from an individual run's task and log detail. This is explicitly a Prefect 2 reference, not current Prefect 3 guidance.
5. [AWS Glue: job run statuses](https://docs.aws.amazon.com/glue/latest/dg/view-job-runs.html) — **Pipelines.** Search, status filters, sortable rows, and job details support run triage without making the summary tiles passive.

### Quality analysis

1. [AWS Glue: data quality scores and anomalies](https://docs.aws.amazon.com/glue/latest/dg/data-quality-viewing-scores-and-anomalies.html) — **Quality.** A selected run scopes the score, trend, anomaly count, and rule/statistic/anomaly details.
2. [AWS Glue: data quality results](https://docs.aws.amazon.com/glue/latest/dg/data-quality-getting-started.html) — **Quality.** Ruleset history expands into individual rule outcomes; a specific run opens detailed results.
3. [Datadog: data observability monitors](https://docs.datadoghq.com/monitors/types/data_observability/) — **Quality.** Quality is broken into interpretable metric families such as freshness, row count, nullness, uniqueness, and distribution statistics.
4. [Soda: product and data-quality concepts](https://docs.soda.io/) — **Quality.** Separate proactive checks/contracts from ongoing observability, then provide a clear path from a failed check to investigation.
5. [Great Expectations: Data Docs](https://docs.greatexpectations.io/docs/core/configure_project_settings/configure_data_docs/) — **Quality.** Present validation results as human-readable records, linked to expectations and their details; retain the observed value beside the pass/fail result.
6. [Evidently: batch monitoring](https://docs-old.evidentlyai.com/user-guide/monitoring/batch_monitoring) — **Quality.** A dataset health overview can link into dedicated data-quality and drift views. This page is for an older Evidently documentation/API line, so only its view organization is used.

## Library documentation checked

Context7 MCP was not available. I checked current official documentation directly instead:

- [React `useEffect`](https://react.dev/reference/react/useEffect) — use effects for synchronization with external systems, include reactive dependencies, clean up subscriptions, and account for Strict Mode's development setup/cleanup cycle.
- [Recharts `ResponsiveContainer`](https://recharts.github.io/en-US/api/ResponsiveContainer/) and [Tooltip](https://recharts.github.io/en-US/api/Tooltip/) — charts can resize with their parent and offer keyboard-supported tooltip behavior.
- [Lucide React](https://lucide.dev/guide/react/) — imported SVG icon components are customizable and tree-shakeable; decorative icons should not replace accessible labels.
- [Plotly responsive layouts](https://plotly.com/javascript/responsive-fluid-layout/) — enable responsive resizing for viewport changes.

## Apple materials guidance

[Apple HIG: Materials](https://developer.apple.com/design/human-interface-guidelines/materials) distinguishes a floating functional layer for navigation/controls from materials used within the content layer. It warns against applying Liquid Glass across content panels, recommends using it sparingly, and calls for testing legibility across backgrounds and transparency settings. The dashboard will therefore use a restrained translucent sidebar/topbar, with clearer and more opaque content panels. A CSS implementation will include a solid fallback and a stronger-contrast treatment when transparency is reduced.

## Patterns to adopt

- Lead with the overview's few high-value totals, then align layer coverage and recent ingestion as peers; make relevant summaries filter or navigate into their underlying records.
- Keep pipeline discovery, individual run state, task dependency view, and logs visibly related. Put dataset selection and the trigger action next to their impact and run context.
- Let quality filters define the scope of every score, table, and signal preview. Keep pass/fail counts and observed values adjacent; use both text/icon and colour for states.
- Use translucent material mainly in navigation and transient controls. Give charts, tables, logs, and dense record panes a steadier dark surface with thin edges and restrained accent colour.
- Consolidate table density, badge dimensions, chart typography, and panel headers so the user learns each pattern once across the three views.
- Implement loading, empty, and error states in the space reserved for each panel so content does not jump when data resolves.
- Use semantic headings, keyboard-visible focus, descriptive chart summaries, and responsive panel stacking rather than shrinking labels below comfortable reading size.
