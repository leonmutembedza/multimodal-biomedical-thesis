import { useEffect, useState } from "react";
import { AlertCircle, CheckCircle2, ChevronLeft, ChevronRight } from "lucide-react";
import { Bar, BarChart, CartesianGrid, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { downloadFile, ml } from "@/lib/ml";
import { RerunBuilder } from "./Playground";
import { formatDate } from "@/lib/pipeline-types";

export type Run = {
  id: string;
  status: "queued" | "running" | "succeeded" | "failed";
  created_at: string;
  config: {
    name: string; dataset: string; version: string; features: string[]; target: string;
    algorithm: string; runtime: string; params: Record<string, number | string>; seed: number;
    packages?: string[]; workspace_files?: string[]; action?: string; code?: string; description?: string;
  };
  metrics: Record<string, number>;
  charts: Record<string, unknown>;
  logs: string;
  duration_s: number;
  resources: object;
  artifacts: string[];
  error?: string;
};

export const panel = "min-w-0 space-y-3 rounded-xl border border-border bg-card p-4 text-sm";
export const field = "max-w-full rounded-md border border-border bg-background px-3 py-2 text-sm";
export const button = "rounded-md bg-primary px-3 py-2 text-sm font-medium text-primary-foreground disabled:opacity-50";
export const runPath = (id: string) => "runs/" + encodeURIComponent(id);
const active = (run: Run) => run.status === "queued" || run.status === "running";

// Keep responses scoped to the selection, including while a new request starts.
export function useResource<T>(path: string, poll?: (value: T) => boolean) {
  const [result, setResult] = useState<{ path: string; data?: T; error?: string }>();
  const [revision, setRevision] = useState(0);
  useEffect(() => {
    if (!path) return;
    let disposed = false;
    let timer: number | undefined;
    async function read() {
      try {
        const data = await ml<T>(path);
        if (disposed) return;
        setResult({ path, data });
        if (poll?.(data)) timer = window.setTimeout(read, 3000);
      } catch (e) {
        if (!disposed) setResult({ path, error: String(e) });
      }
    }
    void read();
    return () => { disposed = true; window.clearTimeout(timer); };
  }, [path, revision, poll]);
  const current = result?.path === path ? result : undefined;
  const refresh = () => setRevision(n => n + 1);
  const notice = current?.error
    ? <p role="alert">{current.error} <button className="underline" onClick={refresh}>Retry</button></p>
    : path && !current ? <p role="status">Loading…</p> : null;
  return { data: current?.data, refresh, notice };
}

export function useAction() {
  const [busy, setBusy] = useState(false);
  const [message, setMessage] = useState("");
  async function perform(task: () => Promise<string>) {
    setBusy(true);
    setMessage("");
    try { setMessage(await task()); }
    catch (e) { setMessage(String(e)); }
    finally { setBusy(false); }
  }
  return { busy, perform, notice: message && <p role="status" className="break-words">{message}</p> };
}

export function Metrics({ run, other }: {
  run: Pick<Run, "metrics">; other?: Pick<Run, "metrics" | "config" | "id">;
}) {
  const keys = [...new Set([...Object.keys(run.metrics), ...Object.keys(other?.metrics ?? {})])];
  if (!keys.length) return <p>No metrics reported.</p>;
  return <div className="overflow-auto"><table className="w-full text-left text-sm tabular-nums">
    <thead><tr><th>Metric</th><th>Selected</th>{other && <th>{other.config.name} · {other.id}</th>}</tr></thead>
    <tbody>{keys.map(key => <tr key={key} className="border-t border-border">
      <th className="py-2 font-normal">{key}</th><td>{run.metrics[key] ?? "—"}</td>
      {other && <td>{other.metrics[key] ?? "—"}</td>}
    </tr>)}</tbody>
  </table></div>;
}

function points(raw: unknown, x: string, y: string) {
  if (!raw || typeof raw !== "object") return [];
  const columns = raw as Record<string, unknown>;
  const xs = columns[x], ys = columns[y];
  const rows = Array.isArray(raw) ? raw : Array.isArray(ys)
    ? ys.map((v, i) => [Array.isArray(xs) ? xs[i] : i, v]) : Object.entries(columns);
  return rows.flatMap((row, i) => {
    const [a, b] = Array.isArray(row) ? row : typeof row === "number" ? [i, row] : [row?.[x], row?.[y]];
    return (typeof a === "string" || Number.isFinite(a)) && Number.isFinite(b) ? [{ x: a, y: b }] : [];
  });
}

export function Charts({ charts }: Pick<Run, "charts">) {
  const matrix = charts.confusion_matrix;
  const label = (i: number) => String(Array.isArray(charts.labels) ? charts.labels[i] ?? i : i);
  return <div className="grid gap-4 xl:grid-cols-2">
    {Array.isArray(matrix) && matrix.length > 0 && matrix.every(Array.isArray) &&
      <div className={panel + " overflow-auto"}><table className="w-full text-center tabular-nums">
        <caption>Confusion matrix · actual rows, predicted columns</caption>
        <thead><tr><th>Actual</th>{matrix[0].map((_: unknown, i: number) => <th key={i}>{label(i)}</th>)}</tr></thead>
        <tbody>{matrix.map((row, i) => <tr key={i}><th>{label(i)}</th>
          {row.map((v: unknown, j: number) => <td key={j} className="border border-border p-2">{String(v)}</td>)}
        </tr>)}</tbody>
      </table></div>}
    {[
      ["roc", "ROC", "fpr", "tpr"], ["pr", "Precision–recall", "recall", "precision"],
      ["importance", "Feature importance", "feature", "importance"],
      ["residuals", "Residuals", "predicted", "residual"],
    ].map(([key, title, x, y]) => {
      const raw = charts[key];
      if (!raw) return null;
      const data = points(raw, x, y);
      const bars = key === "importance";
      const Chart = bars ? BarChart : LineChart;
      return <figure key={key} className={panel}>
        <figcaption>{title} · {y} by {key === "residuals" && Array.isArray(raw) && typeof raw[0] === "number" ? "index" : x}</figcaption>
        {data.length ? <ResponsiveContainer width="100%" height={220}>
          <Chart data={data}>
            <CartesianGrid strokeDasharray="3 3" />
            <XAxis dataKey="x" type={bars ? "category" : "number"} domain={["auto", "auto"]} tick={{ fontSize: 11 }} />
            <YAxis tick={{ fontSize: 11 }} />
            <Tooltip contentStyle={{ background: "var(--card)" }} />
            {bars ? <Bar dataKey="y" name={y} fill="var(--primary)" /> :
              <Line dataKey="y" name={y} stroke="var(--primary)" strokeWidth={2} strokeOpacity={key === "residuals" ? 0 : 1} dot={key === "residuals" || data.length === 1} />}
          </Chart>
        </ResponsiveContainer> : <pre className="max-h-56 overflow-auto">{JSON.stringify(raw, null, 2)}</pre>}
      </figure>;
    })}
  </div>;
}

export function RunDetails({ run }: { run: Run }) {
  const action = useAction();
  const files = new Set(run.artifacts);
  if (run.config.action === "predict" && run.status === "succeeded") files.add("predictions.csv");
  return <section className={panel}>
    <h3 className="break-all font-semibold">{run.id} · {run.status} · {run.duration_s} s</h3>
    <p>{formatDate(run.created_at)} · {run.config.runtime}</p>
    {run.error && <p role="alert">{run.error}</p>}
    <details><summary>Configuration and resources</summary>
      <pre className="max-h-80 overflow-auto">{JSON.stringify({ config: run.config, resources: run.resources }, null, 2)}</pre>
    </details>
    <details><summary>Logs</summary><pre className="max-h-80 overflow-auto whitespace-pre-wrap">{run.logs || "No logs yet."}</pre></details>
    <div className="flex flex-wrap gap-2">{[...files].map(file =>
      <button key={file} className={field} disabled={action.busy} onClick={() => action.perform(async () => {
        await downloadFile(run.id, file);
        return "";
      })}>Download {file}</button>)}</div>
    {action.notice}
  </section>;
}

function Experiment({ run, runs, select }: { run: Run; runs: Run[]; select: (id: string) => void }) {
  const [editing, setEditing] = useState(false);
  const [compare, setCompare] = useState("");
  const other = useResource<Run>(compare ? runPath(compare) : "");
  const action = useAction();
  const c = run.config;
  const baseline = other.data?.config;
  const predict = c.action === "predict";
  if (editing) return <RerunBuilder config={c} cancel={() => setEditing(false)} onRun={select} />;
  return <>
    <section className={panel}>
      <h2 className="text-lg font-semibold">{c.name} · {predict ? "Prediction" : c.algorithm}</h2>
      <p>{c.dataset} · {c.version} · target {c.target || "—"} · seed {c.seed}</p>
      {c.description && <p>{c.description}</p>}
      {!predict && !active(run) && <div className="flex flex-wrap gap-2">
        <button className={button} disabled={action.busy} onClick={() => setEditing(true)}>Edit &amp; rerun</button>
        {!c.workspace_files?.length && <button className={field} disabled={action.busy} onClick={() => {
          void action.perform(async () => {
            const next = await ml<Run>("runs", c);
            select(next.id);
            return "";
          });
        }}>Re-run original configuration</button>}
      </div>}
      {action.notice}
    </section>
    <RunDetails run={run} />
    {!predict && run.status === "succeeded" && <>
      <section className={panel}>
        <label>Compare with <select className={field} value={compare} onChange={e => setCompare(e.target.value)}>
          <option value="">No comparison</option>
          {runs.filter(r => r.id !== run.id && r.status === "succeeded" && r.config.action !== "predict")
            .map(r => <option key={r.id} value={r.id}>{r.config.name} · {r.id}</option>)}
        </select></label>
        {other.notice}
        {baseline && <>
          <p>{baseline.algorithm} · {baseline.dataset} · {baseline.version} · target {baseline.target || "—"} · seed {baseline.seed}</p>
          {(baseline.dataset !== c.dataset || baseline.version !== c.version || baseline.target !== c.target || baseline.seed !== c.seed) &&
            <p role="alert">Dataset, version, target or seed differs. Scores may be incomparable.</p>}
          <p>Verify matching evaluation splits and metric definitions before ranking runs.</p>
        </>}
        <Metrics run={run} other={other.data} />
      </section>
      <Charts charts={run.charts} />
      {other.data && <><h3>Comparison · {other.data.config.name}</h3><Charts charts={other.data.charts} /></>}
      <form className={panel} onSubmit={e => {
        e.preventDefault();
        const form = new FormData(e.currentTarget);
        const name = String(form.get("name")).trim();
        if (!name) return;
        void action.perform(async () => {
          const model = await ml<{ name: string; version: number }>("models", { run_id: run.id, name, description: form.get("description") });
          return "Registered " + model.name + " v" + model.version;
        });
      }}>
        <h3 className="font-semibold">Register model</h3><p className="text-muted-foreground">Reuse a model name to register a new version.</p>
        <label className="block">Name <input className={field} required pattern=".*\S.*" name="name" defaultValue={c.name} /></label>
        <label className="block">Description <textarea className={field} name="description" defaultValue={c.description} /></label>
        <button className={button} disabled={action.busy}>Register model</button>
        {action.notice}
      </form>
    </>}
  </>;
}

const liveRuns = () => true;

export function Experiments({ runId }: { runId: string }) {
  const list = useResource<{ runs: Run[] }>("runs", liveRuns);
  const [id, setId] = useState(runId);
  const [filter, setFilter] = useState<"succeeded" | "failed" | null>(null);
  const detail = useResource<Run>(id ? runPath(id) : "", active);
  const runs = list.data?.runs ?? [];
  const groups = [
    { status: "succeeded", label: "Successful runs", Icon: CheckCircle2, tone: "text-status-success",
      items: runs.filter(r => ["succeeded", "success", "completed", "done"].includes(r.status.toLowerCase())) },
    { status: "failed", label: "Failed runs", Icon: AlertCircle, tone: "text-status-failed",
      items: runs.filter(r => ["failed", "error", "cancelled", "canceled", "timed_out", "timeout"].includes(r.status.toLowerCase())) },
  ] as const;
  const group = groups.find(g => g.status === filter);
  const back = "inline-flex items-center gap-1 rounded-md border border-border px-3 py-2 text-sm hover:bg-muted";

  if (id) return <div className="min-w-0 space-y-4">
    <button className={back} onClick={() => setId("")}>
      <ChevronLeft className="size-4" /> {group?.label ?? "Experiments"}
    </button>
    {detail.notice}
    {detail.data && <Experiment key={id} run={detail.data} runs={runs} select={next => {
      setFilter(null);
      setId(next);
      list.refresh();
    }} />}
  </div>;

  if (group) return <div className="space-y-4">
    <button className={back} onClick={() => setFilter(null)}><ChevronLeft className="size-4" /> Experiments</button>
    {list.notice}
    <section className="overflow-hidden rounded-xl border border-border bg-card">
      <header className="flex items-center justify-between border-b border-border p-4">
        <h1 className="font-semibold">{group.label} · {group.items.length}</h1>
        <button className={field} onClick={list.refresh}>Refresh</button>
      </header>
      <div className="max-h-[calc(100dvh-16rem)] divide-y divide-border overflow-y-auto overscroll-contain">
        {list.data && !group.items.length && <p className="p-5 text-sm text-muted-foreground">No {group.label.toLowerCase()} yet.</p>}
        {group.items.map(run => <button key={run.id} onClick={() => setId(run.id)}
          className="flex w-full items-center gap-3 p-4 text-left hover:bg-accent/40">
          <group.Icon className={`size-5 shrink-0 ${group.tone}`} />
          <span className="min-w-0 flex-1">
            <span className="block truncate font-medium">{run.config.name}</span>
            <span className="block truncate text-xs text-muted-foreground">{run.config.algorithm} · {run.config.dataset} · {run.config.version}</span>
            <span className="text-xs text-muted-foreground">{formatDate(run.created_at)} · {run.duration_s} s</span>
          </span>
          <ChevronRight className="size-4" />
        </button>)}
      </div>
    </section>
  </div>;

  return <div className="flex min-h-[calc(100dvh-6.5rem)] flex-col gap-4">
    <h1 className="text-2xl font-semibold">Experiments</h1>
    {list.notice}
    <div className="mx-auto grid w-full max-w-4xl flex-1 content-center gap-5 sm:grid-cols-2">
      {groups.map(({ status, label, Icon, tone, items }) => <button key={status} onClick={() => setFilter(status)}
        className="group flex min-h-56 flex-col justify-between rounded-xl border border-border bg-card p-6 text-left transition-colors hover:border-primary/50 hover:bg-accent/40">
        <span className="flex w-full items-center justify-between text-lg font-semibold">
          {label}<Icon className={`size-7 ${tone}`} />
        </span>
        <span aria-live="polite" className="text-5xl font-semibold tabular-nums">{list.data ? items.length : "—"}</span>
        <span className="flex w-full items-center justify-between border-t border-border pt-3 text-sm text-muted-foreground group-hover:text-foreground">
          Open <ChevronRight className="size-4" />
        </span>
      </button>)}
    </div>
  </div>;
}
