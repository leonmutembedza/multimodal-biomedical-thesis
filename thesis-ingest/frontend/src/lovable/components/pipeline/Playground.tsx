import { lazy, Suspense, useEffect, useRef, useState } from "react";
import * as monaco from "monaco-editor";
import { BrainCircuit, Check, ChevronLeft, ChevronRight, Code2, FilePlus2, FileText, FlaskConical, FolderOpen, LoaderCircle, Package, Play, Settings2, Table2, Tag, Trash2, Type, Upload } from "lucide-react";
import { Bar, BarChart, CartesianGrid, ResponsiveContainer, Scatter, ScatterChart, Tooltip, XAxis, YAxis } from "recharts";
import { ml } from "@/lib/ml";
import type { Run as ExperimentRun } from "./Experiments";
import { DataLabeling } from "./DataLabeling";

const Editor = lazy(() => import("./WorkbookMonaco"));
type Dataset = { id: string; version: string; name: string };
type Parameter = { key: string; label: string; type: "number" | "select"; default: number | string; min?: number; max?: number; step?: number; options?: string[] };
type Catalog = { datasets: Dataset[]; runtimes: string[]; algorithms: string[]; parameters: Record<string, Parameter[]> };
type Exploration = {
  features: string[];
  targets: string[];
  rows: Record<string, unknown>[];
  splits: Record<string, number>;
  target_classes?: Record<string, string[]>;
  target_counts?: Record<string, { train: number; validation: number; test: number }>;
  stats: Record<string, { min: number; max: number; mean: number; missing: number }>;
  correlations: Record<string, Record<string, number>>;
};
type Run = { id: string; status: string; logs: string; metrics: Record<string, number>; artifacts: string[]; error?: string };
type Cell = { id: string; code: string; runId?: string; type?: "code" | "text"; text?: string };
type NotebookFile = { name: string; content: string };

const panel = "min-w-0 space-y-3 rounded-lg border border-border bg-card p-4";
const field = "mt-1 block w-full min-w-0 rounded-md border border-border bg-background px-2 py-2 text-sm";
const button = "rounded-md border border-border px-3 py-1.5 text-xs font-medium hover:bg-muted disabled:opacity-50";
const primary = "rounded-md bg-primary px-3 py-1.5 text-xs font-medium text-primary-foreground hover:opacity-90 disabled:opacity-50";
const labels: Record<string, string> = {
  logistic: "Logistic regression", forest: "Random forest", xgboost: "XGBoost",
  svm: "Support vector machine", kmeans: "K-means", isolation: "Isolation forest",
  linear: "Linear regression", custom: "Custom notebook",
};
const descriptions: Record<string, string> = {
  logistic: "Classification with a linear decision boundary.",
  forest: "Ensemble of decision trees for classification or regression.",
  xgboost: "Gradient-boosted trees for classification or regression.",
  svm: "Support vector classification or regression with selectable kernels.",
  kmeans: "Group records into a chosen number of clusters.",
  isolation: "Identify unusual records with an isolation forest.",
  linear: "Linear regression or logistic classification.",
  custom: "Write and run your own Python or PyTorch training code.",
};
const message = (error: unknown) => error instanceof Error ? error.message : String(error);
const display = (value: unknown) => value == null ? "—" : typeof value === "object" ? JSON.stringify(value) : String(value);
const defaults = (items: Parameter[] = []) => Object.fromEntries(items.map(item => [item.key, item.default]));

function useData<T>(path: string) {
  const [data, setData] = useState<T>();
  const [error, setError] = useState("");
  const [attempt, retry] = useState(0);
  useEffect(() => {
    let active = true;
    ml<T>(path).then(value => { if (active) setData(value); })
      .catch(e => { if (active) setError(message(e)); });
    return () => { active = false; };
  }, [path, attempt]);
  return { data, fallback: error ? <div role="alert">{error} <button className={button}
    onClick={() => { setError(""); retry(attempt + 1); }}>Retry</button></div> : <p role="status">Loading…</p> };
}

export function Playground({ onRun }: { onRun: (id: string) => void }) {
  const { data, fallback } = useData<Catalog>("datasets");
  const [dataset, selectDataset] = useState<Dataset | null>(null);
  const [section, selectSection] = useState<"explorer" | "builder" | "labeling" | null>(null);
  if (!data) return fallback;
  const datasets = data.datasets.filter(item => /^v3(?:[.-]|$)/i.test(item.version));
  if (!dataset) return <section className="rounded-lg border border-border bg-card">
    <header className="border-b border-border px-4 py-3">
      <h2 className="text-sm font-semibold">Gold V3 datasets <span className="ml-1 font-mono text-muted-foreground">({datasets.length})</span></h2>
      <p className="text-xs text-muted-foreground">Select a dataset to open its explorer and model workspace.</p>
    </header>
    {datasets.length ? <div className="grid gap-3 p-4 sm:grid-cols-2 lg:grid-cols-3">
      {datasets.map(item => <button key={item.id + item.version} type="button"
        onClick={() => selectDataset(item)}
        className="group flex min-h-40 flex-col justify-between rounded-lg border border-border bg-background p-4 text-left transition-colors hover:border-primary/50 hover:bg-accent/40">
        <div className="flex items-start justify-between gap-3">
          <span className="flex size-9 items-center justify-center rounded-md border border-border bg-card text-primary"><BrainCircuit className="size-4" /></span>
          <span className="rounded-md bg-muted px-2 py-0.5 font-mono text-[10px] font-semibold uppercase text-muted-foreground">Gold · {item.version}</span>
        </div>
        <div className="mt-4">
          <div className="font-semibold text-foreground">{item.name}</div>
          <div className="mt-0.5 font-mono text-xs text-muted-foreground">{item.id}</div>
        </div>
        <div className="mt-4 flex items-center justify-between border-t border-border pt-3 text-xs text-muted-foreground">
          <span>Explore features and run models</span><ChevronRight className="size-4" />
        </div>
      </button>)}
    </div> : <p className="p-5 text-sm text-muted-foreground">No V3 Gold datasets are available yet.</p>}
  </section>;

  return <div className="flex min-h-[calc(100vh-6.5rem)] flex-col gap-4 text-sm text-foreground">
    <div className="flex flex-wrap items-center gap-3">
      <button type="button" onClick={() => section ? selectSection(null) : selectDataset(null)}
        className="inline-flex items-center gap-1 rounded-md border border-border bg-card px-2.5 py-1.5 text-xs font-medium hover:bg-muted">
        <ChevronLeft className="size-3.5" /> {section ? "Sections" : "Datasets"}
      </button>
      <div><h2 className="text-sm font-semibold">{dataset.name}</h2><p className="font-mono text-xs text-muted-foreground">{dataset.id} · {dataset.version}</p></div>
    </div>
    {!section ? <div className="mx-auto flex w-full max-w-6xl flex-1 items-center justify-center">
      <div className="grid w-full gap-4 sm:grid-cols-2 lg:grid-cols-3">
      <button type="button" onClick={() => selectSection("explorer")}
        className="group flex min-h-48 flex-col justify-between rounded-lg border border-border bg-card p-5 text-left transition-colors hover:border-primary/50 hover:bg-accent/40">
        <span className="flex size-10 items-center justify-center rounded-md border border-border bg-background text-primary"><Table2 className="size-5" /></span>
        <span className="mt-5"><span className="block text-base font-semibold">Dataset Explorer</span><span className="mt-1 block text-xs text-muted-foreground">Preview Gold rows, features, splits, statistics, and charts.</span></span>
        <span className="mt-5 flex items-center justify-between border-t border-border pt-3 text-xs text-muted-foreground">Open section <ChevronRight className="size-4" /></span>
      </button>
      <button type="button" onClick={() => selectSection("builder")}
        className="group flex min-h-48 flex-col justify-between rounded-lg border border-border bg-card p-5 text-left transition-colors hover:border-primary/50 hover:bg-accent/40">
        <span className="flex size-10 items-center justify-center rounded-md border border-border bg-background text-primary"><FlaskConical className="size-5" /></span>
        <span className="mt-5"><span className="block text-base font-semibold">Model Builder</span><span className="mt-1 block text-xs text-muted-foreground">Configure an algorithm, tune its parameters, or write a custom notebook.</span></span>
        <span className="mt-5 flex items-center justify-between border-t border-border pt-3 text-xs text-muted-foreground">Open section <ChevronRight className="size-4" /></span>
      </button>
      <button type="button" onClick={() => selectSection("labeling")}
        className="group flex min-h-48 flex-col justify-between rounded-lg border border-border bg-card p-5 text-left transition-colors hover:border-primary/50 hover:bg-accent/40">
        <span className="flex size-10 items-center justify-center rounded-md border border-border bg-background text-primary"><Tag className="size-5" /></span>
        <span className="mt-5"><span className="block text-base font-semibold">Data Labeling</span><span className="mt-1 block text-xs text-muted-foreground">Create a target and assign record labels for supervised training.</span></span>
        <span className="mt-5 flex items-center justify-between border-t border-border pt-3 text-xs text-muted-foreground">Open section <ChevronRight className="size-4" /></span>
      </button>
      </div>
    </div> : <Workspace key={dataset.id + dataset.version + section} dataset={dataset} catalog={data} section={section} onRun={onRun} />}
  </div>;
}

function Workspace({ dataset, catalog, section, onRun }: { dataset: Dataset; catalog: Catalog; section: "explorer" | "builder" | "labeling"; onRun: (id: string) => void }) {
  const query = new URLSearchParams({ dataset: dataset.id, version: dataset.version });
  const { data, fallback } = useData<Exploration>("explore?" + query);
  if (!data) return fallback;
  if (section === "explorer") return <Explorer data={data} />;
  if (section === "labeling") return <DataLabeling dataset={dataset} />;
  return <Builder dataset={dataset} catalog={catalog} data={data} onRun={onRun} />;
}

function Explorer({ data }: { data: Exploration }) {
  const [view, setView] = useState("Rows");
  const columns = [...new Set(data.rows.flatMap(row => Object.keys(row)))];
  const numeric = Object.keys(data.stats).filter(key => data.rows.some(row => Number.isFinite(row[key])));
  const [x, setX] = useState(numeric[0]);
  const [y, setY] = useState(numeric[1] ?? numeric[0]);
  const matrix = Object.keys(data.correlations);
  const headers = view === "Rows" ? columns : view === "Statistics"
    ? ["Column", "Min", "Max", "Mean", "Missing"] : ["Column", ...matrix];
  const rows = view === "Rows" ? data.rows.map(row => columns.map(key => row[key]))
    : view === "Statistics" ? Object.entries(data.stats).map(([key, s]) => [key, s.min, s.max, s.mean, s.missing])
    : matrix.map(key => [key, ...matrix.map(other => data.correlations[key][other])]);
  const splits = Object.entries(data.splits).map(([name, count]) => ({ name, count }));
  return <section className={panel + " flex h-[calc(100vh-10.5rem)] min-h-[24rem] flex-col overflow-hidden"}>
    <div className="flex flex-wrap items-center justify-between gap-2">
      <h2 className="font-semibold">Dataset explorer</h2>
      <span className="text-xs text-muted-foreground">{data.rows.length} preview rows · {data.features.length} features</span>
    </div>
    <div className="flex flex-wrap gap-2">{["Rows", "Statistics", "Correlations", "Charts"].map(tab =>
      <button key={tab} aria-pressed={tab === view} className={tab === view ? primary : button}
        onClick={() => setView(tab)}>{tab}</button>)}</div>
    {view !== "Charts" ? <div className="min-h-0 flex-1 overflow-auto">
      {!rows.length ? <p>No {view.toLowerCase()} available.</p> :
        <table aria-label={view} className="w-full whitespace-nowrap text-left font-mono text-xs">
          <thead className="sticky top-0 bg-muted"><tr>{headers.map((h, i) => <th className="p-2" key={i}>{h}</th>)}</tr></thead>
          <tbody className="divide-y divide-border">{rows.map((row, i) => <tr key={i}>{row.map((v, j) =>
            <td key={j} className="p-2" style={view === "Correlations" && typeof v === "number"
              ? { background: `color-mix(in srgb, var(--${v < 0 ? "destructive" : "primary"}) ${Math.abs(v) * 28}%, transparent)` } : undefined}>
              {display(v)}</td>)}</tr>)}</tbody>
        </table>}
    </div> : <div className="grid min-h-0 flex-1 gap-4 overflow-auto md:grid-cols-2">
      <div className="flex min-w-0 flex-col"><h3>Rows per split</h3>
        <p className="text-xs text-muted-foreground">{splits.map(s => s.name + " " + s.count).join(" · ") || "No splits available"}</p>
        {!!splits.length && <div className="min-h-[240px] flex-1"><ResponsiveContainer width="100%" height="100%">
          <BarChart data={splits}><XAxis dataKey="name" /><YAxis allowDecimals={false} /><Tooltip />
            <Bar dataKey="count" fill="var(--primary)" /></BarChart>
        </ResponsiveContainer></div>}
      </div>
      <div className="flex min-w-0 flex-col"><h3>Preview scatter plot</h3>
        {!numeric.length ? <p>No numeric preview columns.</p> : <>
          <div className="flex gap-2">{[x, y].map((value, i) =>
            <select key={i} aria-label={i ? "Y axis" : "X axis"} className={field} value={value}
              onChange={e => (i ? setY : setX)(e.target.value)}>
              {numeric.map(k => <option key={k}>{k}</option>)}</select>)}</div>
          <div className="min-h-[240px] flex-1"><ResponsiveContainer width="100%" height="100%">
            <ScatterChart><CartesianGrid strokeDasharray="3 3" /><XAxis type="number" dataKey="x" name={x} domain={["auto","auto"]} />
              <YAxis type="number" dataKey="y" name={y} domain={["auto","auto"]} /><Tooltip />
              <Scatter fill="var(--primary)" data={data.rows.filter(r => Number.isFinite(r[x]) && Number.isFinite(r[y]))
                .map(r => ({ x: r[x], y: r[y] }))} /></ScatterChart>
          </ResponsiveContainer></div>
        </>}
      </div>
    </div>}
  </section>;
}

function loadCells(key: string): Cell[] {
  try {
    const saved = JSON.parse(localStorage.getItem(key) ?? "null");
    if (Array.isArray(saved) && saved.length && saved.every(c => typeof c?.id === "string" &&
      (c.code === undefined || typeof c.code === "string") && (c.type === undefined || c.type === "code" || c.type === "text") &&
      (c.text === undefined || typeof c.text === "string") && (c.runId === undefined || typeof c.runId === "string"))) return saved;
  } catch { /* Storage can be disabled. Keep editing available in memory. */ }
  return [{ id: "first", code: "# After fitting your model, save it for the Models section:\n# import joblib\n# joblib.dump(model, output_dir / \"model.joblib\")\n" }];
}

function loadFiles(key: string): NotebookFile[] {
  try {
    const saved = JSON.parse(localStorage.getItem(key) ?? "[]");
    if (Array.isArray(saved) && saved.every(f => typeof f?.name === "string" && typeof f.content === "string")) return saved;
  } catch { /* Keep the notebook usable when browser storage is disabled. */ }
  return [];
}

type Rerun = { config: ExperimentRun["config"]; cancel: () => void };

export function RerunBuilder({ config, cancel, onRun }: Rerun & { onRun: (id: string) => void }) {
  const catalog = useData<Catalog>("datasets");
  const query = new URLSearchParams({ dataset: config.dataset, version: config.version });
  const exploration = useData<Exploration>("explore?" + query);
  const dataset = catalog.data?.datasets.find(d => d.id === config.dataset && d.version === config.version);
  return <>
    <div className="flex flex-wrap items-center gap-3">
      <button className={button} onClick={cancel}>Cancel</button>
      <h2 className="font-semibold">Edit &amp; rerun · {config.dataset} · {config.version}</h2>
      <span className="text-sm text-muted-foreground">A new run will be created. The original stays unchanged.</span>
    </div>
    {!!config.workspace_files?.length && <p role="alert">Reattach the original files before running the code or update the code to use other files. {config.workspace_files.join(", ")}</p>}
    {!catalog.data ? catalog.fallback : !dataset ? <p role="alert">This dataset version is unavailable.</p>
      : !exploration.data ? exploration.fallback
      : <Builder dataset={dataset} catalog={catalog.data} data={exploration.data} onRun={onRun} initial={config} />}
  </>;
}

function Builder({ dataset, catalog, data, onRun, initial }: {
  initial?: ExperimentRun["config"];
  dataset: Dataset; catalog: Catalog; data: Exploration; onRun: (id: string) => void;
}) {
  const key = "ml.cells:" + JSON.stringify([dataset.id, dataset.version]);
  const filesKey = "ml.files:" + JSON.stringify([dataset.id, dataset.version]);
  const [cells, setCells] = useState<Cell[]>(() => initial ? [{ id: "first", code: initial.code ?? "" }] : loadCells(key));
  const cellsRef = useRef(cells);
  const [activeCell, setActiveCell] = useState(cells[0]?.id ?? "first");
  const [files, setFiles] = useState(() => initial ? [] : loadFiles(filesKey));
  const packagesKey = "ml.packages:" + JSON.stringify([dataset.id, dataset.version]);
  const [packages, setPackages] = useState<string[]>(() => {
    if (initial) return initial.packages ?? [];
    try { const saved = JSON.parse(localStorage.getItem(packagesKey) ?? "[]"); return Array.isArray(saved) ? saved.filter(p => typeof p === "string") : []; }
    catch { return []; }
  });
  const [packageInput, setPackageInput] = useState("");
  const [installingPackage, setInstallingPackage] = useState("");
  const [packageOperation, setPackageOperation] = useState<"install" | "uninstall" | null>(null);
  const [packageError, setPackageError] = useState("");
  const fileInput = useRef<HTMLInputElement>(null);
  const [storageError, setStorageError] = useState(false);
  const [name, setName] = useState(initial ? initial.name + " · rerun" : dataset.name + " experiment");
  const [description, setDescription] = useState(initial?.description ?? "");
  const [runtime, setRuntime] = useState(initial?.runtime === "cuda" ? "cuda" : "cpu");
  const [algorithm, setAlgorithm] = useState<string | null>(initial?.algorithm ?? null);
  const [target, setTarget] = useState(initial?.target ?? data.targets.find(name => (data.target_counts?.[name]?.train ?? 0) > 0) ?? data.targets[0] ?? "");
  const [selected, setSelected] = useState(initial?.features ?? data.features);
  const [seed, setSeed] = useState(String(initial?.seed ?? 42));
  const [params, setParams] = useState<Record<string, number | string>>(() => ({ ...defaults(catalog.parameters[initial?.algorithm ?? catalog.algorithms[0]]), ...initial?.params }));
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [settingsOpen, setSettingsOpen] = useState(false);
  const [packagesOpen, setPackagesOpen] = useState(false);
  const custom = algorithm === "custom";
  const supervised = !!algorithm && !custom && algorithm !== "kmeans" && algorithm !== "isolation";
  const task = algorithm === "logistic" ? "classification" : String(params.task ?? "classification");
  const classes = data.target_classes?.[target] ?? [];
  const counts = data.target_counts?.[target];
  const available = data.features.filter(f => (!supervised && !custom) || f !== target);
  const features = selected.filter(f => (!supervised && !custom) || f !== target);
  const [search, setSearch] = useState("");
  const fields = (catalog.parameters[algorithm ?? ""] ?? []).filter(f =>
    !(algorithm === "linear" && task === "regression" && ["max_iter", "C"].includes(f.key)));
  const invalid = fields.find(f => {
    const value = Number(params[f.key]);
    return f.type === "number" && (params[f.key] === "" || value < f.min! || value > f.max!
      || (f.step === 1 && !Number.isInteger(value)));
  });
  const warning = !data.splits.train || !data.splits.test ? "Gold data needs both training and test rows."
    : supervised && !counts?.train ? "Choose a labeled target, add labels in Data Labeling, or use an unsupervised algorithm."
    : supervised && task === "classification" && classes.length < 2 ? "Classification needs at least two training classes. Choose another target or add labels."
    : supervised && task === "regression" && classes.some(c => !Number.isFinite(Number(c))) ? "Regression needs a numeric target. Choose another target or switch to classification."
    : algorithm === "kmeans" && Number(params.n_clusters) > data.splits.train ? "Reduce clusters to the number of training rows or fewer."
    : !features.length ? "Select at least one feature."
    : invalid ? `Check the allowed range for ${invalid.label}.` : "";
  const cloud = runtime === "dataproc" || runtime === "vertex";

  function save(next: Cell[]) {
    cellsRef.current = next;
    setCells(next);
    if (initial) return;
    try {
      localStorage.setItem(key, JSON.stringify(next));
      setStorageError(false);
    } catch { setStorageError(true); }
  }

  function saveFiles(next: NotebookFile[]) {
    setFiles(next);
    if (initial) return;
    try { localStorage.setItem(filesKey, JSON.stringify(next)); setStorageError(false); }
    catch { setStorageError(true); }
  }

  function savePackages(next: string[]) {
    setPackages(next);
    if (initial) return;
    try { localStorage.setItem(packagesKey, JSON.stringify(next)); setStorageError(false); }
    catch { setStorageError(true); }
  }

  async function installPackage() {
    const value = packageInput.trim().toLowerCase();
    if (!value || installingPackage) return;
    if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$/.test(value)) { setPackageError("Enter a package name using letters, numbers, dots, underscores or hyphens."); return; }
    const next = [...new Set([...packages, value])];
    setInstallingPackage(value);
    setPackageOperation("install");
    setPackageError("");
    try {
      await ml<{ installed: string[] }>("packages", { dataset: dataset.id, version: dataset.version, runtime, packages: next });
      savePackages(next);
      setPackageInput("");
    } catch (e) { setPackageError(message(e)); }
    finally { setInstallingPackage(""); setPackageOperation(null); }
  }

  async function removePackage(value: string) {
    setInstallingPackage(value);
    setPackageOperation("uninstall");
    setPackageError("");
    const remaining = packages.filter(p => p !== value);
    try {
      await ml<{ removed: string }>("packages/remove", {
        dataset: dataset.id, version: dataset.version, runtime, packages: remaining, remove: value,
      });
      savePackages(remaining);
    } catch (e) { setPackageError(message(e)); }
    finally { setInstallingPackage(""); setPackageOperation(null); }
  }

  async function uploadFiles(list: FileList | null) {
    if (!list) return;
    try {
      const additions: NotebookFile[] = [];
      for (const file of Array.from(list)) {
        const name = file.name;
        if (!/^[A-Za-z0-9_.-]{1,120}$/.test(name) || name === "." || name === "..") throw Error("Use simple file names with letters, numbers, dots, underscores or hyphens.");
        if (file.size > 512_000) throw Error(`${name} is larger than 512 KB.`);
        const bytes = new Uint8Array(await file.arrayBuffer());
        let binary = "";
        for (let i = 0; i < bytes.length; i += 0x8000) binary += String.fromCharCode(...bytes.subarray(i, i + 0x8000));
        additions.push({ name, content: btoa(binary) });
      }
      const merged = [...files.filter(f => !additions.some(a => a.name === f.name)), ...additions];
      if (merged.reduce((n, f) => n + f.content.length, 0) > 1_600_000) throw Error("Notebook files must total about 1.2 MB or less.");
      saveFiles(merged);
      setError("");
    } catch (e) { setError(message(e)); }
  }

  function addTextFile() {
    const name = window.prompt("New file name", "notes.txt");
    if (!name) return;
    if (!/^[A-Za-z0-9_.-]{1,120}$/.test(name) || name === "." || name === "..") { setError("Use letters, numbers, dots, underscores or hyphens in file names."); return; }
    saveFiles([...files.filter(file => file.name !== name), { name, content: btoa("") }]);
    setError("");
  }

  async function submit(cell?: Cell) {
    setError("");
    try {
      if (!name.trim() || !runtime || !algorithm) throw Error("Choose a model, runtime and run name.");
      if (!custom && warning) throw Error(warning);
      if (custom && !cell?.code.trim()) throw Error("Enter code to execute.");
      if (!/^\d+$/.test(seed) || Number(seed) > 4294967295) throw Error("Seed must be an integer from 0 to 4294967295.");
      if (cloud && !window.confirm(`Send ${dataset.name} (${dataset.version}), configuration and any code to ${runtime}? Remote processing can incur charges. Confirm this run?`)) return;
      setBusy(true);
      const run = await ml<Run>("runs", {
        name: name.trim(), description, dataset: dataset.id, version: dataset.version, features,
        target: supervised || custom ? target : "", algorithm, runtime: custom ? runtime : "cpu", params, seed: Number(seed),
        ...(cell && { code: cell.code, files, packages }), ...(cloud && { confirm_cloud: true }),
      });
      if (cell && !initial) save(cells.map(c => c.id === cell.id ? { ...c, runId: run.id } : c));
      else onRun(run.id);
    } catch (e) { setError(message(e)); }
    finally { setBusy(false); }
  }
  const submitRef = useRef(submit);
  submitRef.current = submit;

  if (!algorithm) return <section className="space-y-4 rounded-lg border border-border bg-card p-4">
    <header className="border-b border-border pb-3">
      <h2 className="text-base font-semibold">Choose an algorithm</h2>
      <p className="text-xs text-muted-foreground">{data.features.length} features · {data.splits.train ?? 0} training rows · {data.splits.test ?? 0} test rows · {data.targets.filter(t => data.target_counts?.[t]?.train).length} labeled targets</p>
    </header>
    <div className="grid gap-3 sm:grid-cols-2 xl:grid-cols-4">
      {catalog.algorithms.map(item => <button key={item} type="button"
        onClick={() => { setAlgorithm(item); setError(""); setSearch(""); setParams(defaults(catalog.parameters[item])); }}
        className="group flex min-h-40 flex-col justify-between rounded-lg border border-border bg-background p-4 text-left transition-colors hover:border-primary/50 hover:bg-accent/40">
        <div className="flex items-start justify-between gap-3">
          <span className="flex size-9 items-center justify-center rounded-md border border-border bg-card text-primary"><BrainCircuit className="size-4" /></span>
          <span className="rounded-md bg-muted px-2 py-0.5 font-mono text-[10px] font-semibold uppercase text-muted-foreground">{item === "custom" ? "Python" : item === "kmeans" ? "Clustering" : item === "isolation" ? "Anomaly detection" : item === "logistic" ? "Classification" : "Classification / regression"}</span>
        </div>
        <div className="mt-4"><span className="block font-semibold">{labels[item] ?? item}</span><span className="mt-1 block text-xs text-muted-foreground">{descriptions[item] ?? "Configure and train this algorithm."}</span></div>
        <div className="mt-4 flex items-center justify-between border-t border-border pt-3 text-xs text-muted-foreground">{item === "custom" ? "Open notebook" : "Configure training"} <ChevronRight className="size-4" /></div>
      </button>)}
    </div>
  </section>;

  return <section className={panel}>
    <header className="flex flex-wrap items-center gap-3 border-b border-border pb-3">
      {!initial && <button type="button" className={button} onClick={() => setAlgorithm(null)}><ChevronLeft className="mr-1 inline size-3.5" />Algorithms</button>}
      <div><h2 className="font-semibold">{labels[algorithm]} training</h2><p className="text-xs text-muted-foreground">{descriptions[algorithm]}</p></div>
    </header>
    <fieldset disabled={busy} className="min-w-0 space-y-4">
      {!custom && <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-3">
        <label>Run name<input className={field} value={name} onChange={e => setName(e.target.value)} /></label>
        {supervised && <label>Prediction target<select className={field} value={target}
          onChange={e => setTarget(e.target.value)}>
          <option value="">None</option>{data.targets.map(t => <option key={t} disabled={!data.target_counts?.[t]?.train}
            value={t}>{t} · {data.target_counts?.[t]?.train ?? 0} labeled train</option>)}</select></label>}
        <label>Random seed<input type="number" min="0" className={field} value={seed} onChange={e => setSeed(e.target.value)} /></label>
        <label>Description<input className={field} value={description} onChange={e => setDescription(e.target.value)} /></label>
      </div>}
      {!custom && <div className="flex flex-wrap gap-x-6 gap-y-2 rounded-lg bg-muted/60 p-3 text-sm">
        <strong>CPU</strong><span>{supervised ? counts?.train ?? 0 : data.splits.train ?? 0} training rows</span>
        <span>{supervised ? counts?.test ?? 0 : data.splits.test ?? 0} test rows{supervised && " with labels"}</span>
        {supervised && task === "classification" && <span>{classes.length} training classes</span>}
        <span>{features.length} of {available.length} features</span>
      </div>}
      {supervised && !!counts?.train && !counts.test && <p className="text-sm text-muted-foreground">No labeled test rows. Training can run, but evaluation scores will be unavailable.</p>}
      {!custom && <details className="rounded-lg border border-border p-3 text-sm"><summary className="cursor-pointer">Features · {features.length} selected</summary>
        <div className="my-2 flex gap-2"><input className={field + " mt-0 flex-1"} type="search" placeholder="Search features" aria-label="Search features" value={search} onChange={e => setSearch(e.target.value)}/><button className={button} onClick={() => setSelected(data.features)}>All</button>
          <button className={button} onClick={() => setSelected([])}>Clear</button></div>
        <div className="grid max-h-44 gap-2 overflow-auto sm:grid-cols-3">
          {available.filter(f => f.toLowerCase().includes(search.toLowerCase())).map(f => <label key={f} className="break-all">
            <input type="checkbox" checked={selected.includes(f)} onChange={e => setSelected(e.target.checked
              ? [...selected, f] : selected.filter(k => k !== f))} /> {f}</label>)}
        </div>
      </details>}
      {!custom && <section className="space-y-2 rounded-md border border-border p-3">
        <div className="flex items-center justify-between"><h3 className="font-medium">Training parameters</h3>
          <button className={button} onClick={() => setParams(defaults(catalog.parameters[algorithm]))}>Reset defaults</button></div>
        <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-3">
          {fields.map(parameter => <label key={parameter.key}>
            {parameter.label} {parameter.type === "number" && <span className="text-xs text-muted-foreground">{parameter.min}–{parameter.max}</span>}
            {parameter.type === "select" ? <select className={field} value={String(params[parameter.key] ?? parameter.default)}
              onChange={e => setParams(current => ({ ...current, [parameter.key]: e.target.value }))}>
              {parameter.options?.map(option => <option key={option} value={option}>{option}</option>)}
            </select> : <input className={field} type="number" min={parameter.min} max={parameter.max} step={parameter.step}
              value={params[parameter.key] ?? parameter.default}
              onChange={e => setParams(current => ({ ...current, [parameter.key]: e.target.value === "" ? "" : Number(e.target.value) }))} />}
          </label>)}
        </div>
      </section>}
      {!custom ? <div className="flex flex-wrap items-center justify-end gap-3 border-t border-border pt-4">
        {warning && <p role="alert" className="mr-auto text-sm text-destructive">{warning}</p>}
        <button disabled={!!warning || !name.trim()} className={primary + " px-5 py-2.5 text-sm"} onClick={() => submit()}>{busy ? "Starting…" : initial ? "Start new run" : "Train model"}</button></div> : <>
        {storageError && <p role="alert">Browser storage unavailable. Copy your code before leaving.</p>}
        <div className="grid h-[calc(100vh-12rem)] min-h-[32rem] min-w-0 overflow-hidden rounded-md border border-border lg:grid-cols-[240px_minmax(0,1fr)_auto]">
          <aside className="min-h-0 min-w-0 overflow-auto border-b border-border bg-muted/30 lg:border-b-0 lg:border-r"
            onDragOver={e => { e.preventDefault(); e.dataTransfer.dropEffect = "copy"; }} onDrop={e => { e.preventDefault(); void uploadFiles(e.dataTransfer.files); }}>
            <div className="flex items-center justify-between border-b border-border px-3 py-2"><span className="flex items-center gap-2 text-xs font-semibold"><FolderOpen className="size-4" /> Files</span>
              <span className="flex gap-1"><button type="button" title="New text file" aria-label="New text file" className={button} onClick={addTextFile}><FilePlus2 className="size-3.5" /></button>
                <button type="button" title="Upload files" aria-label="Upload files" className={button} onClick={() => fileInput.current?.click()}><Upload className="size-3.5" /></button></span>
              <input ref={fileInput} type="file" multiple className="hidden" onChange={e => { void uploadFiles(e.target.files); e.currentTarget.value = ""; }} />
            </div>
            <div className="overflow-auto p-2 text-xs">
              <button type="button" className="flex w-full items-center gap-2 rounded px-2 py-1.5 text-left text-muted-foreground hover:bg-accent" title="Gold dataset, available as df"><FileText className="size-3.5" /> data.csv <span className="ml-auto text-[10px]">Gold</span></button>
              <div className="my-2 border-t border-border" />
              {files.map(file => <div key={file.name} className="flex items-center gap-1 rounded hover:bg-accent">
                <span className="flex min-w-0 flex-1 items-center gap-2 px-2 py-1.5"><FileText className="size-3.5 shrink-0" /><span className="truncate">{file.name}</span></span>
                <button type="button" aria-label={`Delete ${file.name}`} title="Delete file" className="mr-1 rounded p-1 text-muted-foreground hover:text-destructive" onClick={() => saveFiles(files.filter(f => f.name !== file.name))}><Trash2 className="size-3.5" /></button>
              </div>)}
              {!files.length && <p className="px-2 py-1 text-muted-foreground">Drop files here, or use Upload. Notebook code can read them from workspace_dir.</p>}
            </div>
          </aside>
          <div className="min-h-0 min-w-0 space-y-3 overflow-y-auto overscroll-contain bg-background p-3">
          {cells.map((cell, i) => <div key={cell.id} className="group min-w-0" onClick={() => setActiveCell(cell.id)}>
            <div id={"ml-cell-" + cell.id} className={`min-w-0 space-y-2 rounded-md border p-3 transition-colors ${activeCell === cell.id ? "border-primary ring-1 ring-primary/40" : "border-border hover:border-primary/50"}`}>
              <div className="flex h-7 items-center justify-between">
                <button type="button" title="Run cell (Ctrl+Enter)" aria-label={`Run cell ${i + 1}`} className={`${primary} flex items-center gap-1`} disabled={busy || cell.type === "text"} onClick={() => submit(cell)}><Play className="size-3" fill="currentColor" />Run</button>
                {activeCell === cell.id && <button type="button" title="Delete cell" aria-label={`Delete cell ${i + 1}`} className="rounded p-1.5 text-muted-foreground hover:bg-destructive/10 hover:text-destructive" onClick={() => {
                  const next = cells.filter(c => c.id !== cell.id); save(next); setActiveCell(next[Math.min(i, next.length - 1)]?.id ?? "");
                }}><Trash2 className="size-4" /></button>}
              </div>
              {cell.type === "text" ? <textarea aria-label={`Text cell ${i + 1}`} className="min-h-12 w-full resize-y rounded bg-transparent p-2 text-sm outline-none" placeholder="Write text…" value={cell.text ?? ""} onChange={e => save(cells.map(c => c.id === cell.id ? { ...c, text: e.target.value } : c))} /> : <div>
                <Suspense fallback={<p>Loading editor…</p>}>
                  <Editor height={`${Math.max(40, (cell.code.split("\n").length + 1) * 19)}px`} language="python"
                    value={cell.code} options={{ readOnly: busy, ariaLabel: "Code cell " + (i + 1), minimap: { enabled: false }, scrollBeyondLastLine: false, automaticLayout: true, lineNumbersMinChars: 3, glyphMargin: true }}
                    onMount={editor => {
                      editor.addCommand(monaco.KeyMod.CtrlCmd | monaco.KeyCode.Enter, () => {
                        const current = cellsRef.current.find(c => c.id === cell.id);
                        if (current) void submitRef.current(current);
                      });
                      editor.addCommand(monaco.KeyMod.Shift | monaco.KeyCode.Enter, () => {
                        const currentCells = cellsRef.current;
                        const current = currentCells.find(c => c.id === cell.id);
                        if (current) void submitRef.current(current);
                        const index = currentCells.findIndex(c => c.id === cell.id);
                        let next = currentCells[index + 1];
                        if (!next) {
                          next = { id: crypto.randomUUID(), code: "\n" };
                          save([...currentCells, next]);
                        }
                        setActiveCell(next.id);
                        requestAnimationFrame(() => {
                          const element = document.getElementById("ml-cell-" + next!.id);
                          element?.scrollIntoView({ behavior: "smooth", block: "nearest" });
                          element?.querySelector<HTMLElement>(".monaco-editor, textarea")?.focus();
                        });
                      });
                    }}
                    onChange={code => save(cells.map(c => c.id === cell.id ? { ...c, code: code ?? "" } : c))} />
                </Suspense>
              </div>}
              {cell.runId && cell.type !== "text" && <Output key={cell.runId} id={cell.runId} onRun={onRun} />}
            </div>
            <div className="flex h-10 items-center justify-center gap-2 opacity-0 transition-opacity group-hover:opacity-100 focus-within:opacity-100">
              <button type="button" className={button} onClick={() => { const next = [...cells]; next.splice(i + 1, 0, { id: crypto.randomUUID(), code: "\n" }); save(next); setActiveCell(next[i + 1].id); }}>+ <Code2 className="mr-1 inline size-3.5" />Code</button>
              <button type="button" className={button} onClick={() => { const next = [...cells]; next.splice(i + 1, 0, { id: crypto.randomUUID(), code: "", type: "text", text: "" }); save(next); setActiveCell(next[i + 1].id); }}>+ <Type className="mr-1 inline size-3.5" />Text</button>
            </div>
          </div>)}
          {!cells.length && <div className="flex justify-center gap-2 py-4"><button type="button" className={button} onClick={() => { const cell = { id: crypto.randomUUID(), code: "\n" }; save([cell]); setActiveCell(cell.id); }}>+ Code</button><button type="button" className={button} onClick={() => { const cell = { id: crypto.randomUUID(), code: "", type: "text" as const, text: "" }; save([cell]); setActiveCell(cell.id); }}>+ Text</button></div>}
          </div>
          <aside className={`min-h-0 min-w-0 overflow-y-auto border-t border-border bg-muted/20 transition-[width] lg:border-l lg:border-t-0 ${settingsOpen || packagesOpen ? "lg:w-72" : "lg:w-12"}`}>
            <button type="button" aria-label="Notebook settings" title="Notebook settings" aria-expanded={settingsOpen} onClick={() => { setSettingsOpen(!settingsOpen); setPackagesOpen(false); }}
              className={`flex h-11 w-full items-center gap-2 border-b border-border px-3 text-xs font-medium hover:bg-accent ${settingsOpen || packagesOpen ? "justify-start" : "justify-center"}`}>
              <Settings2 className="size-4 shrink-0" />{(settingsOpen || packagesOpen) && <span>Notebook settings</span>}
            </button>
            <button type="button" aria-label="Packages" title="Packages" aria-expanded={packagesOpen} onClick={() => { setPackagesOpen(!packagesOpen); setSettingsOpen(false); }}
              className={`flex h-11 w-full items-center gap-2 border-b border-border px-3 text-xs font-medium hover:bg-accent ${settingsOpen || packagesOpen ? "justify-start" : "justify-center"}`}>
              <Package className="size-4 shrink-0" />{(settingsOpen || packagesOpen) && <span>Packages</span>}
              {!settingsOpen && !packagesOpen && packages.length > 0 && <span className="sr-only">{packages.length} added</span>}
            </button>
            {settingsOpen && <div className="space-y-3 overflow-auto p-3 text-xs">
              <label className="block">Run name<input className={field} value={name} onChange={e => setName(e.target.value)} /></label>
              <label className="block">Runtime<select className={field} value={runtime} onChange={e => setRuntime(e.target.value)}>
                {catalog.runtimes.map(r => <option key={r} value={r}>{r === "cuda" ? "GPU (CUDA)" : "CPU"}</option>)}</select></label>
              <label className="block">Target<select className={field} value={target} onChange={e => setTarget(e.target.value)}>
                <option value="">None</option>{data.targets.map(t => <option key={t} value={t}>{t} · {data.target_counts?.[t]?.train ?? 0} labeled train</option>)}</select></label>
              <label className="block">Random seed<input type="number" min="0" className={field} value={seed} onChange={e => setSeed(e.target.value)} /></label>
              <label className="block">Description<input className={field} value={description} onChange={e => setDescription(e.target.value)} /></label>
              <details className="rounded-lg border border-border p-3 text-sm"><summary className="cursor-pointer">Features · {features.length} selected</summary>
                <div className="my-2 flex gap-2"><input className={field + " mt-0 flex-1"} type="search" placeholder="Search features" aria-label="Search features" value={search} onChange={e => setSearch(e.target.value)}/><button className={button} onClick={() => setSelected(data.features)}>All</button><button className={button} onClick={() => setSelected([])}>Clear</button></div>
                <div className="grid max-h-44 gap-2 overflow-auto">{available.filter(f => f.toLowerCase().includes(search.toLowerCase())).map(f => <label key={f} className="break-all"><input type="checkbox" checked={selected.includes(f)} onChange={e => setSelected(e.target.checked ? [...selected, f] : selected.filter(k => k !== f))} /> {f}</label>)}</div>
              </details>
              {cloud && <p>Remote execution may transfer data and incur charges. Each run asks for confirmation.</p>}
              <button className={`${primary} w-full`} onClick={() => submit(cells.find(c => c.code.trim()))}>Run notebook</button>
            </div>}
            {packagesOpen && <section className="space-y-2 overflow-auto p-3 text-xs">
              <h3 className="font-semibold">Notebook packages</h3>
              <p className="text-[11px] text-muted-foreground">Install Python packages for notebook runs. Names only, such as scipy or librosa.</p>
              <div className="flex gap-1"><input aria-label="Package name" className={field + " mt-0 min-w-0"} placeholder="package-name" value={packageInput} disabled={!!installingPackage} onChange={e => setPackageInput(e.target.value)} onKeyDown={e => { if (e.key === "Enter") { e.preventDefault(); void installPackage(); } }} />
                <button type="button" className={button} disabled={!!installingPackage || !packageInput.trim()} onClick={() => void installPackage()}>{installingPackage ? <LoaderCircle className="size-3.5 animate-spin" /> : "Add"}</button></div>
              {installingPackage && <p role="status" className="flex items-center gap-2 text-muted-foreground"><LoaderCircle className="size-3.5 animate-spin" />{packageOperation === "uninstall" ? "Uninstalling" : "Installing"} {installingPackage}…</p>}
              {packageError && <p role="alert" className="break-words text-destructive">{packageError}</p>}
              {packages.length > 0 && <ul className="space-y-1">{packages.map(pkg => <li key={pkg} className="flex items-center justify-between gap-2 rounded bg-muted/50 px-2 py-1 font-mono"><span className="truncate">{pkg}</span><span className="flex items-center gap-1">{installingPackage === pkg ? <LoaderCircle aria-label="Uninstalling" className="size-3.5 animate-spin text-muted-foreground" /> : <Check aria-label="Installed" className="size-3.5 text-primary" />}<button type="button" disabled={!!installingPackage} className="text-muted-foreground hover:text-destructive disabled:opacity-50" aria-label={`Uninstall ${pkg}`} onClick={() => void removePackage(pkg)}><Trash2 className="size-3.5" /></button></span></li>)}</ul>}
            </section>}
          </aside>
        </div>
      </>}
    </fieldset>
    {busy && <p role="status">Submitting…</p>}
    {error && <p role="alert">{error}</p>}
  </section>;
}

function Output({ id, onRun }: { id: string; onRun: (id: string) => void }) {
  const [run, setRun] = useState<Run>();
  const [error, setError] = useState("");
  const [attempt, retry] = useState(0);
  useEffect(() => {
    let active = true;
    let timer: number;
    async function poll() {
      try {
        const next = await ml<Run>("runs/" + encodeURIComponent(id));
        if (!active) return;
        setRun(next);
        if (!/^(success|succeeded|completed|done|failed|error|cancelled|canceled|timed_out|timeout|stopped)$/i.test(next.status))
          timer = window.setTimeout(poll, 2000);
      } catch (e) { if (active) setError(message(e)); }
    }
    poll();
    return () => { active = false; window.clearTimeout(timer); };
  }, [id, attempt]);
  return <div className="space-y-2 text-xs">
    {error && <p role="alert">{error} <button className={button} onClick={() => { setError(""); retry(attempt + 1); }}>Retry output</button></p>}
    {run && <pre aria-label="Cell result" className="max-h-64 overflow-auto whitespace-pre-wrap break-words rounded bg-muted p-3">
      {[run.logs, run.error].filter(Boolean).join("\n") || (run.status === "succeeded" ? "Cell completed with no printed output." : "")}
    </pre>}
  </div>;
}
