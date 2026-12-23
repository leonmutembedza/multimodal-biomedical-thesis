import { lazy, Suspense, useCallback, useEffect, useState } from "react";
import {
  Activity,
  Bell,
  Bot,
  Boxes,
  FlaskConical,
  SquareTerminal,
  ChevronDown,
  Waves,
  Clock,
  Database,
  Download,
  FileWarning,
  FileCode2,
  Gauge,
  Layers3,
  LayoutDashboard,
  Link2,
  Menu,
  Moon,
  Network,
  Play,
  RefreshCw,
  Search,
  Settings2,
  ShieldCheck,
  Sun,
  X,
  type LucideIcon,
} from "lucide-react";
import {
  apiUrl,
  type AirflowRun,
  type AirflowDag,
  type AirflowTask,
  type Overview,
  type PageId,
  type SilverDataset,
} from "@/lib/pipeline-types";
import { OverviewView } from "@/components/pipeline/OverviewView";
import { PipelinesView } from "@/components/pipeline/PipelinesView";
import { BronzeCatalogView } from "@/components/pipeline/BronzeCatalogView";
import { MedallionLayerView } from "@/components/pipeline/MedallionLayerView";
import { CommandPalette, type QuickAction } from "@/components/pipeline/CommandPalette";
import { SettingsView } from "@/components/pipeline/SettingsView";
import { WorkbookView } from "@/components/pipeline/WorkbookView";

const Playground = lazy(() => import("@/components/pipeline/Playground").then(m => ({ default: m.Playground })));
const Agents = lazy(() => import("@/components/pipeline/Agents").then(m => ({ default: m.Agents })));
const Experiments = lazy(() => import("@/components/pipeline/Experiments").then(m => ({ default: m.Experiments })));
const Models = lazy(() => import("@/components/pipeline/Models").then(m => ({ default: m.Models })));

const mlPages: [string, PageId, LucideIcon][] = [
  ["Playground", "Playground", SquareTerminal],
  ["Agents", "Agents", Bot],
  ["Experiments", "Experiments", FlaskConical],
  ["Models", "Models", Boxes],
];

const NAV_GROUPS: {
  title: string;
  items: [string, PageId, LucideIcon][];
}[] = [
  {
    title: "Pipelines",
    items: [
      ["Running pipelines", "Running pipelines", Activity],
      ["Trigger ingestion", "Trigger ingestion", Play],
      ["Airflow runs", "Airflow runs", Activity],
      ["Catalog run history", "Catalog run history", Clock],
      ["Failures & retries", "Failures & retries", FileWarning],
    ],
  },
  {
    title: "Bronze Layer",
    items: [["Dataset catalog", "Bronze Layer", Database]],
  },
  {
    title: "Silver Layer",
    items: [
      ["Dataset catalog", "Silver catalog", Database],
      ["Processing runs", "Silver processing runs", Activity],
      ["Quality checks", "Silver quality checks", ShieldCheck],
    ],
  },
  {
    title: "Gold Layer",
    items: [
      ["Dataset catalog", "Gold catalog", Database],
      ["Processing runs", "Gold processing runs", Layers3],
      ["Quality checks", "Gold quality checks", Gauge],
      ["Dataset lineage", "Gold lineage", Network],
    ],
  },
  { title: "AI/ML", items: mlPages },
];

export default function LovableDashboard() {
  const [data, setData] = useState<Overview | null>(null);
  const [airflowRuns, setAirflowRuns] = useState<AirflowRun[]>([]);
  const [ingestionDags, setIngestionDags] = useState<AirflowDag[]>([]);
  const [silverRegistry, setSilverRegistry] = useState<SilverDataset[]>([]);
  const [silverError, setSilverError] = useState("");
  const [apiConnected, setApiConnected] = useState<boolean | null>(null);
  const [apiError, setApiError] = useState("");
  const [airflowError, setAirflowError] = useState("");
  const [page, setPage] = useState<PageId>("Overview");
  const [mlRun, setMlRun] = useState("");
  useEffect(() => {
    if (page !== "Experiments") setMlRun("");
  }, [page]);
  const isMl = mlPages.some(([, id]) => id === page);
  const [workbookOpened, setWorkbookOpened] = useState(false);
  useEffect(() => {
    if (page === "Workbook") setWorkbookOpened(true);
  }, [page]);
  const [expanded, setExpanded] = useState<Record<string, boolean>>({
    Pipelines: true,
    "Bronze Layer": true,
    "Silver Layer": true,
    "Gold Layer": true,
    "AI/ML": true,
  });
  useEffect(() => {
    const group = NAV_GROUPS.find(({ items }) => items.some(([, target]) => target === page));
    if (group) setExpanded(prev => ({ ...prev, [group.title]: true }));
  }, [page]);
  const [collapsed, setCollapsed] = useState(false);
  useEffect(() => setCollapsed(localStorage.getItem("sidebar-collapsed") === "true"), []);
  const [mobileNavOpen, setMobileNavOpen] = useState(false);
  const [selected, setSelected] = useState("");
  const [query, setQuery] = useState("");
  const [quickOpen, setQuickOpen] = useState(false);
  const [quickQuery, setQuickQuery] = useState("");
  const [refreshing, setRefreshing] = useState(false);
  const [busy, setBusy] = useState(false);
  const [notice, setNotice] = useState("");
  const [shareNotice, setShareNotice] = useState("");
  const [dark, setDark] = useState(false);
  const [pipelineRunId, setPipelineRunId] = useState("");
  const [pipelineDagId, setPipelineDagId] = useState("thesis_ingestion");
  const [pipelineRunDataset, setPipelineRunDataset] = useState("vitaldb");
  const [pipelineRunKind, setPipelineRunKind] = useState<"ingestion" | "silver" | "gold">("ingestion");
  const [pipelineTasks, setPipelineTasks] = useState<AirflowTask[]>([]);
  const [pipelineTaskError, setPipelineTaskError] = useState("");
  const [taskRefresh, setTaskRefresh] = useState(0);

  useEffect(() => {
    if (!data) {
      if (selected) setSelected("");
      return;
    }
    if (!data.datasets.some((dataset) => dataset.id === selected)) {
      setSelected(data.datasets[0]?.id ?? "");
    }
  }, [data, selected]);

  useEffect(() => {
    const saved = localStorage.getItem("thesis-dashboard-theme");
    const isDark = saved === "dark";
    setDark(isDark);
    document.documentElement.classList.toggle("dark", isDark);
  }, []);

  const toggleTheme = () => {
    setDark((prev) => {
      const next = !prev;
      document.documentElement.classList.toggle("dark", next);
      localStorage.setItem("thesis-dashboard-theme", next ? "dark" : "light");
      return next;
    });
  };

  const refresh = useCallback(async (manual = false) => {
    if (manual) setRefreshing(true);
    let localApiReachable = false;
    try {
      const health = await fetch(apiUrl("/api/health"));
      if (!health.ok) throw new Error(`Local API health check returned HTTP ${health.status}.`);
      localApiReachable = true;
      setApiConnected(true);
      const r = await fetch(apiUrl("/api/overview"));
      const contentType = r.headers.get("content-type") || "";
      if (!r.ok || !contentType.includes("application/json")) {
        const body = contentType.includes("application/json") ? await r.json() : null;
        throw new Error(body?.error || `Overview request returned HTTP ${r.status} or an invalid response.`);
      }
      const j = await r.json();
      setData(j);
      setApiConnected(true);
      setApiError("");
    } catch (error) {
      setData(null);
      setApiConnected(localApiReachable);
      const detail = error instanceof Error ? error.message : "Unknown connection error.";
      setApiError(localApiReachable
        ? `The API is reachable on port 8000, but it could not load the catalog overview: ${detail}`
        : `Could not connect to the local API on port 8000: ${detail}`);
      setAirflowRuns([]);
      setSilverRegistry([]);
      setSilverError(localApiReachable ? "Catalog overview is unavailable." : "API not connected");
      setAirflowError(localApiReachable ? "Catalog overview is unavailable." : "API not connected");
      setPipelineTasks([]);
      if (manual) window.setTimeout(() => setRefreshing(false), 350);
      return;
    }
    try {
      const r = await fetch(apiUrl("/api/airflow/runs"));
      const contentType = r.headers.get("content-type") || "";
      if (!r.ok || !contentType.includes("application/json")) {
        const body = contentType.includes("application/json") ? await r.json() : null;
        throw new Error(body?.error || "Airflow API is unavailable.");
      }
      const j = await r.json();
      // Airflow can return null configuration for runs without parameters.
      setAirflowRuns((j.dag_runs ?? []).map((run: AirflowRun) => ({
        ...run, conf: run.conf ?? {},
      })));
      setAirflowError("");
    } catch (error) {
      setAirflowRuns([]);
      setAirflowError(error instanceof Error ? error.message : "Airflow API unavailable");
    }
    try {
      const r = await fetch(apiUrl("/api/airflow/dags?pipeline=ingestion"));
      if (!r.ok) throw new Error("Ingestion DAG discovery is unavailable.");
      const j = await r.json();
      setIngestionDags(j.dags || []);
    } catch {
      setIngestionDags([{ dag_id: "thesis_ingestion", description: "Built-in ingestion DAG" }]);
    }
    try {
      const r = await fetch(apiUrl("/api/silver/datasets"));
      const contentType = r.headers.get("content-type") || "";
      if (!r.ok || !contentType.includes("application/json")) throw new Error("Silver dataset registry is unavailable.");
      const j = await r.json();
      setSilverRegistry(j.datasets || []);
      setSilverError("");
    } catch (error) {
      setSilverRegistry([]);
      setSilverError(error instanceof Error ? error.message : "Silver dataset registry is unavailable.");
    } finally {
      if (manual) window.setTimeout(() => setRefreshing(false), 350);
    }
  }, []);

  useEffect(() => {
    void refresh(false);
  }, [refresh]);

  useEffect(() => {
    if (!["Trigger ingestion", "Running pipelines"].includes(page) || !pipelineRunId || !apiConnected) return;
    let stopped = false;
    let timer: number | undefined;
    const controller = new AbortController();
    const loadTasks = async () => {
      try {
        const response = await fetch(
          apiUrl(`/api/airflow/runs/${encodeURIComponent(pipelineRunId)}/tasks?dag_id=${encodeURIComponent(pipelineDagId)}`),
          { signal: controller.signal },
        );
        const body = await response.json();
        if (!response.ok) throw new Error(body.error || "Could not load Airflow task progress");
        if (stopped) return;
        const tasks: AirflowTask[] = body.task_instances || [];
        setPipelineTasks(tasks);
        setPipelineTaskError("");
        const active = tasks.some((task) =>
          ["queued", "scheduled", "running", "restarting", "up_for_retry", "deferred"].includes(
            (task.state || "").toLowerCase(),
          ),
        );
        if (active || !tasks.length) timer = window.setTimeout(loadTasks, 3000);
      } catch (error) {
        if (!stopped && !(error instanceof DOMException && error.name === "AbortError")) {
          setPipelineTaskError(error instanceof Error ? error.message : "Could not load Airflow task progress");
        }
      }
    };
    void loadTasks();
    return () => {
      stopped = true;
      controller.abort();
      if (timer) window.clearTimeout(timer);
    };
  }, [page, pipelineRunId, pipelineDagId, apiConnected, taskRefresh]);

  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === "k") {
        e.preventDefault();
        setQuickOpen(true);
        setQuickQuery("");
      }
      if (e.key === "Escape") setQuickOpen(false);
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, []);

  const trigger = async (
    dataset: string,
    pipeline: "ingestion" | "silver" | "gold",
    executor: "local" | "spark",
    sparkMaster: string,
    sparkDriverHost: string,
    ingestionDagId?: string,
  ) => {
    if (!dataset) return;
    setSelected(dataset);
    setBusy(true);
    setNotice("");
    const dagId = pipeline === "ingestion" ? ingestionDagId || "thesis_ingestion" : { silver: "thesis_silver", gold: "thesis_gold" }[pipeline];
    if (!apiConnected) {
      setNotice("API not connected. Start the local API and refresh before running a pipeline.");
      setBusy(false);
      return;
    }
    try {
      const endpoint = pipeline === "silver" ? "/api/silver/runs" : "/api/airflow/runs";
      const body =
        pipeline === "silver"
          ? { dataset_id: dataset, execution_mode: executor, spark_master: sparkMaster, spark_driver_host: sparkDriverHost }
          : { dataset, pipeline, dag_id: dagId, executor, spark_master: sparkMaster, spark_driver_host: sparkDriverHost };
      const r = await fetch(apiUrl(endpoint), {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      });
      const j = await r.json();
      if (!r.ok) throw new Error(j.error || "Airflow trigger failed");
      setNotice(`${pipeline} pipeline started · ${j.dag_run_id || dataset}`);
      setPipelineRunId(String(j.dag_run_id || ""));
      setPipelineDagId(dagId);
      setPipelineRunDataset(dataset);
      setPipelineRunKind(pipeline);
      void refresh(false);
    } catch (e) {
      setNotice(e instanceof Error ? e.message : "Could not trigger pipeline");
    } finally {
      setBusy(false);
    }
  };

  const exportSummary = () => {
    if (!data) return;
    const rows = [
      ["Dataset", "ID", "Modality", "Records", "Bronze files", "Bytes", "Latest status"],
      ...data.datasets.map((d) => [
        d.name,
        d.id,
        d.modality,
        String(d.records),
        String(d.files),
        String(d.bytes),
        d.status || "not started",
      ]),
    ];
    const csv = rows.map((row) => row.map((v) => `"${String(v).replaceAll('"', '""')}"`).join(",")).join("\n");
    const link = document.createElement("a");
    link.href = URL.createObjectURL(new Blob([csv], { type: "text/csv;charset=utf-8" }));
    link.download = "biomedical-dataset-summary.csv";
    link.click();
    URL.revokeObjectURL(link.href);
  };

  const shareDashboard = async () => {
    try {
      await navigator.clipboard.writeText(window.location.href);
      setShareNotice("Link copied");
    } catch {
      setShareNotice("Copy URL");
    }
    window.setTimeout(() => setShareNotice(""), 2400);
  };

  const activeRunCount = airflowRuns.filter((r) => ["queued", "running"].includes(r.state.toLowerCase())).length;

  const quickActions: QuickAction[] = [
    ...mlPages.map(([label, target, Icon]) => ({
      group: "Navigate", label, hint: "AI/ML", Icon,
      run: () => { setPage(target); },
    })),
    { group: "Navigate", label: "Overview", hint: "Ingestion totals and layer coverage", Icon: LayoutDashboard, run: () => setPage("Overview") },
    { group: "Navigate", label: "Workbook", hint: "Edit projects and Airflow DAGs", Icon: FileCode2, run: () => setPage("Workbook") },
    { group: "Navigate", label: "Running pipelines", hint: "Monitor active Airflow DAG runs", Icon: Activity, run: () => setPage("Running pipelines") },
    { group: "Navigate", label: "Trigger ingestion", hint: "Launch Bronze, Silver, or Gold DAG", Icon: Play, run: () => setPage("Trigger ingestion") },
    { group: "Navigate", label: "Bronze Layer", hint: "Browse raw records and previews", Icon: Database, run: () => setPage("Bronze Layer") },
    { group: "Navigate", label: "Silver Layer", hint: "Validated catalog and quality checks", Icon: Waves, run: () => setPage("Silver catalog") },
    { group: "Navigate", label: "Gold Layer", hint: "Curated ML-ready catalog and lineage", Icon: Layers3, run: () => setPage("Gold catalog") },
    { group: "Actions", label: "Export dataset summary", hint: "Download CSV report", Icon: Download, run: exportSummary },
    { group: "Actions", label: "Share dashboard", hint: "Copy current link", Icon: Link2, run: () => void shareDashboard() },
  ].filter((a) => `${a.group} ${a.label} ${a.hint}`.toLowerCase().includes(quickQuery.toLowerCase()));

  const isPipelinePage = (
    ["Running pipelines", "Trigger ingestion", "Airflow runs", "Catalog run history", "Failures & retries"] as PageId[]
  ).includes(page);

  const navigate = (next: PageId) => {
    setPage(next);
    setMobileNavOpen(false);
  };

  return (
    <div className={`flex bg-background text-foreground ${page === "Overview" || page === "Agents" || isPipelinePage ? "h-dvh overflow-hidden" : "min-h-screen"}` }>
      <aside
        className={`fixed inset-y-0 left-0 z-40 flex w-60 flex-col border-r border-sidebar-border bg-sidebar text-sidebar-foreground transition-transform lg:static lg:translate-x-0 ${collapsed ? "lg:hidden" : ""} ${
          mobileNavOpen ? "translate-x-0" : "-translate-x-full"
        }`}
      >
        <div className="flex h-14 items-center justify-between border-b border-sidebar-border px-4">
          <div className="flex items-center gap-2.5">
            <span className="flex size-7 items-center justify-center rounded-md bg-primary text-xs font-bold text-primary-foreground">
              MB
            </span>
            <div className="leading-tight">
              <div className="text-sm font-semibold tracking-tight text-foreground">Multimodal</div>
              <div className="font-mono text-[10px] uppercase tracking-wider text-muted-foreground">
                Biomedical Lake
              </div>
            </div>
          </div>
          <button
            type="button"
            onClick={() => setMobileNavOpen(false)}
            className="rounded-md p-1 text-muted-foreground hover:bg-sidebar-accent lg:hidden"
            aria-label="Close navigation"
          >
            <X className="size-4" />
          </button>
        </div>

        <nav className="flex-1 space-y-1 overflow-y-auto p-3" aria-label="Pipeline sections">
          <button
            type="button"
            onClick={() => navigate("Overview")}
            className={`flex w-full items-center gap-2.5 rounded-md px-2.5 py-2 text-sm font-medium transition-colors ${
              page === "Overview"
                ? "bg-sidebar-accent text-sidebar-accent-foreground"
                : "text-sidebar-foreground hover:bg-sidebar-accent/60"
            }`}
          >
            <LayoutDashboard className="size-4" />
            <span>Overview</span>
          </button>
          <button type="button" onClick={() => navigate("Workbook")} className={`flex w-full items-center gap-2.5 rounded-md px-2.5 py-2 text-sm font-medium transition-colors ${page === "Workbook" ? "bg-sidebar-accent text-sidebar-accent-foreground" : "text-sidebar-foreground hover:bg-sidebar-accent/60"}`}>
            <FileCode2 className="size-4"/><span>Workbook</span>
          </button>

          {NAV_GROUPS.map(({ title, items }, index) => {
            const isOpen = Boolean(expanded[title]);
            const hasActive = items.some(([, target]) => target === page);
            return (
              <div key={title} className="pt-3">
                <button type="button" aria-expanded={isOpen} aria-controls={`nav-group-${index}`}
                  onClick={() => setExpanded(prev => ({ ...prev, [title]: !prev[title] }))}
                  className={`group flex w-full items-center gap-2 rounded-md px-2.5 py-1.5 text-xs font-medium transition-colors hover:bg-sidebar-accent hover:text-sidebar-accent-foreground ${hasActive ? "text-primary" : "text-muted-foreground"}`}>
                  {title}
                  <ChevronDown aria-hidden="true" className={`size-3.5 transition-all motion-reduce:transition-none ${isOpen ? "lg:opacity-0 lg:group-hover:opacity-100 lg:group-focus-visible:opacity-100" : "-rotate-90"}`} />
                  {title === "Pipelines" && activeRunCount > 0 && (
                    <span className="ml-auto rounded-full bg-primary/15 px-1.5 py-0.5 font-mono text-[10px] font-semibold text-primary">
                      {activeRunCount}
                    </span>
                  )}
                </button>
                <div id={`nav-group-${index}`} hidden={!isOpen}>
                  {items.map(([label, target, ItemIcon]) => (
                    <button key={target} type="button" onClick={() => navigate(target)}
                      aria-current={page === target ? "page" : undefined}
                      className={`flex w-full items-center gap-2.5 rounded-md px-2.5 py-1.5 text-left text-sm transition-colors ${page === target
                        ? "bg-primary/10 font-medium text-primary"
                        : "text-sidebar-foreground hover:bg-sidebar-accent hover:text-sidebar-accent-foreground"}`}>
                      <ItemIcon className="size-4 shrink-0" />
                      {label}
                    </button>
                  ))}
                </div>
              </div>
            );
          })}
        </nav>

        <div className="border-t border-sidebar-border p-3 space-y-2">
          <button
            type="button"
            onClick={() => navigate("Settings")}
            className={`flex w-full items-center gap-2.5 rounded-md px-2.5 py-2 text-sm font-medium transition-colors ${
              page === "Settings" ? "bg-sidebar-accent text-sidebar-accent-foreground" : "hover:bg-sidebar-accent/60"
            }`}
          >
            <Settings2 className="size-4" />
            <span>Settings</span>
          </button>
          <div className="flex items-center gap-2.5 rounded-md border border-sidebar-border bg-card px-2.5 py-2">
            <span className="flex size-7 items-center justify-center rounded-full bg-primary/15 font-mono text-xs font-semibold text-primary">
              LM
            </span>
            <div className="min-w-0 leading-tight">
              <div className="truncate text-xs font-semibold text-foreground">Leon Mutembedza</div>
              <div className="truncate text-[11px] text-muted-foreground">Research workspace</div>
            </div>
          </div>
        </div>
      </aside>

      <div className="flex min-w-0 flex-1 flex-col">
        <header className="sticky top-0 z-30 flex h-14 shrink-0 items-center justify-between gap-3 border-b border-border bg-background/95 px-4 backdrop-blur sm:px-6">
          <div className="flex items-center gap-2.5 text-sm">
            <button
              type="button"
              onClick={() => setMobileNavOpen(true)}
              className="rounded-md p-1.5 text-muted-foreground hover:bg-muted lg:hidden"
              aria-label="Open navigation"
            >
              <Menu className="size-4" />
            </button>
            <button type="button" className="hidden rounded-md p-1.5 text-muted-foreground hover:bg-muted lg:inline-flex"
              aria-expanded={!collapsed} title={collapsed ? "Expand navigation" : "Collapse navigation"}
              onClick={() => {
                setCollapsed(!collapsed);
                localStorage.setItem("sidebar-collapsed", String(!collapsed));
              }}>
              <Menu className="size-4" />
            </button>
            <span className="hidden text-muted-foreground sm:inline">Workspace</span>
            <span className="hidden text-muted-foreground sm:inline">/</span>
            <span className="font-semibold text-foreground">{page}</span>
          </div>

          <div className="flex items-center gap-2">
            <div className="relative hidden items-center md:flex">
              <Search className="pointer-events-none absolute left-2.5 size-3.5 text-muted-foreground" />
              <input
                value={query}
                onChange={(e) => setQuery(e.target.value)}
                placeholder="Filter datasets, runs…"
                className="w-56 rounded-md border border-input bg-card py-1.5 pl-8 pr-14 text-xs text-foreground outline-none focus:ring-2 focus:ring-ring"
              />
              <button
                type="button"
                onClick={() => setQuickOpen(true)}
                className="absolute right-1.5 rounded border border-border bg-muted px-1.5 py-0.5 font-mono text-[10px] text-muted-foreground hover:text-foreground"
              >
                ⌘K
              </button>
            </div>

            <span
              className={`hidden items-center gap-1.5 rounded-full border px-2.5 py-1 font-mono text-[11px] sm:inline-flex ${
                apiConnected === false
                  ? "border-status-failed/30 bg-status-failed/10 text-status-failed"
                  : apiConnected === null
                    ? "border-status-queued/30 bg-status-queued/10 text-status-queued"
                    : "border-status-success/30 bg-status-success/10 text-status-success"
              }`}
            >
              <span className={`size-1.5 rounded-full ${apiConnected === false ? "bg-status-failed" : apiConnected === null ? "bg-status-queued" : "bg-status-success"}`} />
              {apiConnected === false ? "API not connected" : apiConnected === null ? "Connecting to API" : "API connected"}
            </span>

            <button
              type="button"
              onClick={() => void refresh(true)}
              aria-label="Refresh data"
              className="rounded-md border border-border bg-card p-1.5 text-muted-foreground transition-colors hover:bg-muted hover:text-foreground"
            >
              <RefreshCw className={`size-4 ${refreshing ? "animate-spin" : ""}`} />
            </button>
            <button
              type="button"
              onClick={toggleTheme}
              aria-label="Toggle theme"
              className="rounded-md border border-border bg-card p-1.5 text-muted-foreground transition-colors hover:bg-muted hover:text-foreground"
            >
              {dark ? <Sun className="size-4" /> : <Moon className="size-4" />}
            </button>
            <button
              type="button"
              onClick={() => navigate("Failures & retries")}
              aria-label="View pipeline failures"
              className="relative rounded-md border border-border bg-card p-1.5 text-muted-foreground transition-colors hover:bg-muted hover:text-foreground"
            >
              <Bell className="size-4" />
              {(data?.failures.length ?? 0) > 0 && (
                <span className="absolute right-1 top-1 size-1.5 rounded-full bg-status-failed" />
              )}
            </button>
          </div>
        </header>

        <main className={page === "Workbook" ? "min-h-0 w-full flex-1 p-0" : page === "Playground" ? "min-w-0 w-full flex-1 p-4 sm:p-6" : page === "Agents" ? "min-h-0 flex-1 overflow-hidden" : isPipelinePage ? "mx-auto min-h-0 w-full max-w-7xl flex-1 overflow-auto p-3 sm:p-4 xl:p-6" : page === "Overview" ? "mx-auto min-h-0 w-full max-w-7xl flex-1 overflow-hidden p-3 sm:p-4 xl:p-6" : "mx-auto w-full max-w-7xl flex-1 p-4 sm:p-6"}>
          {workbookOpened && <div hidden={page !== "Workbook"}><WorkbookView /></div>}
          {page === "Settings" && <SettingsView onSaved={() => void refresh(true)} />}
          {page === "Workbook" || (page === "Settings" && !data) ? null : isMl ? (
            <Suspense fallback={<div className="p-6 text-sm text-muted-foreground">Opening {page}…</div>}>
              {page === "Playground" && <Playground onRun={id => { setMlRun(id); navigate("Experiments"); }} />}
              {page === "Agents" && <Agents />}
              {page === "Experiments" && <Experiments runId={mlRun} />}
              {page === "Models" && <Models overview={data} onRun={id => { setMlRun(id); navigate("Experiments"); }} />}
            </Suspense>
          ) : !data ? (
            <section className="mx-auto mt-10 max-w-xl rounded-lg border border-border bg-card p-8 text-center shadow-sm" role="status">
              <div className={`mx-auto flex size-11 items-center justify-center rounded-full ${apiConnected ? "bg-status-queued/10 text-status-queued" : "bg-status-failed/10 text-status-failed"}`}>
                <FileWarning className="size-5" />
              </div>
              <h1 className="mt-4 text-lg font-semibold text-foreground">
                {apiConnected ? "API connected, catalog unavailable" : apiConnected === null ? "Connecting to API" : "API not connected"}
              </h1>
              <p className="mt-2 text-sm text-muted-foreground">
                {apiConnected === null ? "Connecting to the local pipeline API…" : apiError || "Start the local API service, then try again."}
              </p>
              <button
                type="button"
                onClick={() => void refresh(true)}
                disabled={refreshing}
                className="mt-5 inline-flex items-center gap-2 rounded-md bg-primary px-4 py-2 text-sm font-medium text-primary-foreground disabled:opacity-60"
              >
                <RefreshCw className={`size-4 ${refreshing ? "animate-spin" : ""}`} />
                Retry connection
              </button>
              <button type="button" className="ml-3 text-sm text-primary underline" onClick={() => navigate("Workbook")}>
                Open project workbook
              </button>
            </section>
          ) : <>
          {page === "Overview" && (
            <OverviewView
              data={data}
              query={query}
              refreshing={refreshing}
              shareNotice={shareNotice}
              onRefresh={() => void refresh(true)}
              onExport={exportSummary}
              onShare={() => void shareDashboard()}
              onNavigate={navigate}
            />
          )}
          {isPipelinePage && (
            <PipelinesView
              page={page}
              data={data}
              query={query}
              selected={selected}
              setSelected={setSelected}
              airflowRuns={airflowRuns}
              ingestionDags={ingestionDags}
              airflowError={airflowError}
              silverRegistry={silverRegistry}
              silverError={silverError}
              busy={busy}
              notice={notice}
              pipelineRunId={pipelineRunId}
              pipelineDagId={pipelineDagId}
              pipelineRunDataset={pipelineRunDataset}
              pipelineRunKind={pipelineRunKind}
              pipelineTasks={pipelineTasks}
              pipelineTaskError={pipelineTaskError}
              onSelectRun={(run) => {
                const kind = run.dag_id.replace("thesis_", "") as "ingestion" | "silver" | "gold";
                const dataset = String(run.conf.dataset ?? "all");
                setPipelineDagId(run.dag_id);
                setPipelineRunId(run.dag_run_id);
                setPipelineRunDataset(dataset);
                setPipelineRunKind(["ingestion", "silver", "gold"].includes(kind) ? kind : "ingestion");
                setPipelineTasks([]);
                setPipelineTaskError("");
                setTaskRefresh((value) => value + 1);
              }}
              onTrigger={(d, p, ex, sm, sdh, dag) => void trigger(d, p, ex, sm, sdh, dag)}
              onTaskRefresh={() => setTaskRefresh((value) => value + 1)}
            />
          )}
          {page === "Bronze Layer" && (
            <BronzeCatalogView
              data={data}
              query={query}
              selected={selected}
              setSelected={setSelected}
            />
          )}
          {!isPipelinePage && page !== "Overview" && page !== "Bronze Layer" && (
            <MedallionLayerView
              page={page}
              data={data}
              query={query}
              airflowError={airflowError}
            />
          )}
          </>}
        </main>
      </div>

      {quickOpen && (
        <CommandPalette
          actions={quickActions}
          query={quickQuery}
          setQuery={setQuickQuery}
          onClose={() => setQuickOpen(false)}
        />
      )}
    </div>
  );
}
