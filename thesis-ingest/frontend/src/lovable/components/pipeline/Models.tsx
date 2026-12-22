import { useState } from "react";
import { Archive, Boxes, ChevronLeft, ChevronRight, Download, FlaskConical, Radio } from "lucide-react";
import { downloadFile, ml } from "@/lib/ml";
import { apiUrl, formatDate, type Overview } from "@/lib/pipeline-types";
import { Charts, Metrics, button, field, panel, runPath, useAction, useResource, type Run } from "./Experiments";

type Model = {
  id: string; family: string; name: string; version: number; run_id: string; status: string;
  description: string; created_at: string; config: Run["config"]; metrics: Run["metrics"];
  service: { active?: string; last_version?: string; updated?: string; requests?: number; errors?: number; seconds?: number };
};
type Props = { overview: Overview | null; onRun: (id: string) => void };
type Lineage = { splits: Record<string,number>; records: number; test: string[]; counts: Record<string,number> | null; sha256: string };
type Preview = { total: number; predictions: Record<string, string>[] };
const poll = () => true;
const working = (r: Run) => ["queued", "running"].includes(r.status);
const secondary = field + " inline-flex items-center gap-2 hover:bg-muted disabled:opacity-50";
const next: Record<string,string> = { experimental: "candidate", candidate: "approved", approved: "deployed" };
const tabs = ["Overview", "Performance", "Versions", "Parameters", "Lineage", "Files", "Inference", "Deployment"];
const sections = [
  ["Model registry", Boxes, "Review training results and compare versions"],
  ["Deployed models", Radio, "Manage running and stopped endpoints"],
  ["Inference playground", FlaskConical, "Test records, enter features or upload a CSV"],
  ["Archived models", Archive, "Review and restore saved versions"],
] as const;
const title = (m: Model) => m.name + " · v" + m.version;

export function Models({ overview, onRun }: Props) {
  const list = useResource<{models: Model[]}>("models", poll);
  const [section, open] = useState(-1);
  const [id, select] = useState("");
  const [query, search] = useState("");
  const [filters, filter] = useState<Record<string,string>>({});
  const models = list.data?.models ?? [];
  const selected = models.find(m => m.id === id);
  const current = models.filter(m => m.status !== "archived");
  const groups = [current, models.filter(m => m.service.last_version === m.id),
    current.filter(m => m.config.runtime === "cpu"), models.filter(m => m.status === "archived")];
  const facets = (m: Model): Record<string,string> => ({
    Dataset: m.config.dataset, Modality: overview?.datasets.find(d => d.id === m.config.dataset)?.modality || "Other",
    Algorithm: m.config.algorithm, Status: m.status,
  });
  const group = groups[section] ?? [];
  const visible = group.filter(m => [m.name,m.config.dataset,m.config.algorithm,m.config.target].join(" ").toLowerCase().includes(query.toLowerCase())
    && Object.entries(filters).every(([k,v]) => !v || facets(m)[k] === v));
  if (!list.data) return list.notice;
  if (selected) return <div className="space-y-4">
    <button className={secondary} onClick={() => select("")}><ChevronLeft size={16}/>{sections[section][0]}</button>
    <Workspace key={id} model={selected} versions={models.filter(m => m.family === selected.family)}
      select={select} refresh={list.refresh} initial={section === 1 ? "Deployment" : section === 2 ? "Inference" : "Overview"}
      overview={overview} onRun={onRun}/>
  </div>;
  if (section < 0) return <div className="mx-auto max-w-5xl space-y-5">
    <h1 className="text-2xl font-semibold">Models</h1>
    <div className="grid gap-4 sm:grid-cols-2">{sections.map(([label,Icon,hint],i) =>
      <button key={label} onClick={() => { open(i); search(""); filter({}); }}
        className="group flex min-h-48 flex-col rounded-xl border border-border bg-card p-6 text-left transition hover:border-primary hover:shadow-sm">
        <span className="flex w-full items-center justify-between"><Icon className="size-7 text-primary"/>
          <span className="text-3xl font-semibold tabular-nums">{i === 1 ? current.filter(m => m.status === "deployed").length : groups[i].length}</span></span>
        <span className="mt-6 text-lg font-semibold">{label}</span>
        <span className="mt-1 text-sm text-muted-foreground">{hint}</span>
        <span className="mt-5 flex items-center gap-1 text-sm text-primary">Open <ChevronRight size={15}/></span>
      </button>)}</div>
    {!models.length && <p>Register a successful training run in Experiments to get started.</p>}
  </div>;
  return <section className="space-y-4">
    <button className={secondary} onClick={() => open(-1)}><ChevronLeft size={16}/>Models</button>
    <h1 className="text-xl font-semibold">{sections[section][0]}</h1>
    <div className="flex flex-wrap gap-2">
      <input type="search" aria-label="Search models" className={field + " flex-1"} placeholder="Search models or targets" value={query} onChange={e => search(e.target.value)}/>
      {["Dataset","Modality","Algorithm","Status"].map(k => <select className={field} key={k} aria-label={k}
        value={filters[k] ?? ""} onChange={e => filter({...filters,[k]:e.target.value})}>
        <option value="">{k} · all</option>{[...new Set(group.map(m => facets(m)[k]))].map(v => <option key={v}>{v}</option>)}
      </select>)}
    </div>
    <div className="max-h-[60dvh] space-y-2 overflow-y-auto">
      {!visible.length && <p className={panel}>No matching models.</p>}
      {visible.map(m => <button key={m.id} onClick={() => select(m.id)}
        className="flex w-full items-center gap-3 rounded-lg border border-border bg-card p-4 text-left hover:border-primary">
        <span className="min-w-0 flex-1"><strong className="block truncate">{title(m)}</strong>
          <span className="text-xs text-muted-foreground">{m.config.dataset} · {m.config.algorithm} · {m.config.target || "Unsupervised"} · {formatDate(m.created_at)}</span></span>
        <span className="rounded-full bg-muted px-3 py-1 text-xs capitalize">{section === 1 ? m.status === "deployed" ? "Running" : "Stopped" : m.status}</span><ChevronRight size={16}/>
      </button>)}
    </div>
  </section>;
}

function Workspace({model:m, versions, select, refresh, onRun, initial}: Props & {
  model: Model; versions: Model[]; select: (id:string)=>void; refresh:()=>void; initial:string;
}) {
  const [tab, show] = useState(initial);
  const [other, compare] = useState("");
  const action = useAction();
  const c = m.config;
  const run = useResource<Run>(runPath(m.run_id));
  const baseline = versions.find(v => v.id === other);
  const source = useResource<Lineage>(["Lineage","Inference"].includes(tab) ? "models/"+m.id+"/lineage" : "");
  const lineage = source.data?.counts;
  const active = m.status === "deployed";
  const archived = m.status === "archived";
  const service = m.service;
  const requests = service.requests ?? 0;
  const url = new URL(apiUrl("/api/ml/deployments/" + m.family + "/predict"), window.location.origin).href;
  const change = (status:string, model = m) => action.perform(async () => {
    await ml("models/" + model.id + "/status", {status});
    refresh();
    if (model.id !== m.id) select(model.id);
    return "Model updated";
  });
  const deploy = (model:Model) => {
    if (service.active && service.active !== model.id && !window.confirm("Switch the live endpoint to " + title(model) + "?")) return;
    void change("deployed",model);
  };
  return <>
    <header className={panel}>
      <div className="flex flex-wrap items-center gap-3">
        <h1 className="mr-auto break-all text-xl font-semibold">{title(m)}</h1>
        <span className="rounded-full bg-muted px-3 py-1 capitalize">{m.status}</span>
        {next[m.status] && <button className={button} disabled={action.busy} onClick={() => m.status === "approved" ? deploy(m) : change(next[m.status])}>
          {m.status === "approved" ? "Deploy" : m.status === "candidate" ? "Approve" : "Mark candidate"}</button>}
        <button className={secondary} disabled={action.busy} onClick={() => change(archived ? "unarchive" : "archived")}>
          {archived ? "Unarchive" : active ? "Stop and archive" : "Archive"}</button>
      </div>
      <p className="text-muted-foreground">{c.dataset} · {c.version} · {c.algorithm} · {c.runtime.toUpperCase()}</p>
      {action.notice}
    </header>
    <nav className="flex gap-2 overflow-x-auto border-b border-border" aria-label="Model sections">{tabs.map(t =>
      <button key={t} aria-pressed={tab === t} className={"border-b-2 px-3 py-2 text-sm " + (tab === t ? "border-primary text-primary" : "border-transparent text-muted-foreground hover:text-foreground")} onClick={() => show(t)}>{t}</button>)}</nav>
    {tab === "Overview" && <section className={panel}>
      <p>{m.description || c.description || "No description"}</p>
      <p>Registered {formatDate(m.created_at)} · {c.features.length} input features · Target {c.target || "None"}</p>
      {run.data && <p>Training started {formatDate(run.data.created_at)} · {run.data.duration_s.toFixed(2)} seconds</p>}
      <Metrics run={m}/><button className={secondary} onClick={() => onRun(m.run_id)}>Open training experiment</button>
    </section>}
    {tab === "Performance" && <section className={panel}><Metrics run={m}/>{run.notice}{run.data && <Charts charts={run.data.charts}/>}</section>}
    {tab === "Versions" && <section className={panel}>
      {versions.map(v => <div key={v.id} className="flex flex-wrap items-center gap-3 border-b border-border py-2">
        <button className="mr-auto text-left hover:underline" onClick={() => select(v.id)}>v{v.version} · {v.config.algorithm} · {v.status} · {formatDate(v.created_at)}</button>
        {v.id === m.id ? "Selected" : <button className={secondary} onClick={() => compare(v.id)}>Compare</button>}
        {v.status === "approved" && service.active && <button disabled={action.busy} className={secondary} onClick={() => deploy(v)}>
          {v.version < (versions.find(x => x.id === service.active)?.version ?? 0) ? "Roll back" : "Switch live version"}</button>}
      </div>)}
      {baseline && <><p>v{m.version} compared with v{baseline.version} · {baseline.config.dataset} · {baseline.config.version} · {baseline.config.target || "No target"}</p>
        <Metrics run={m} other={{id:"v"+baseline.version,config:baseline.config,metrics:baseline.metrics}}/></>}
    </section>}
    {tab === "Parameters" && <section className={panel}>
      {Object.entries({seed:c.seed,...c.params}).map(([k,v]) => <div key={k} className="flex justify-between border-b border-border py-1"><span>{k}</span><strong>{String(v)}</strong></div>)}
      <h3 className="font-semibold">Input features</h3><div className="flex max-h-72 flex-wrap gap-2 overflow-auto">{c.features.map(f => <code key={f} className="rounded bg-muted p-1">{f}</code>)}</div>
    </section>}
    {tab === "Lineage" && <section className={panel}>
      <h2 className="font-semibold">{c.dataset} · Gold version {c.version}</h2>
      {source.notice}
      {source.data && <>
        <p>Training input · {source.data.records} distinct records · {Object.entries(source.data.splits).map(([k,v]) => v+" "+k+" rows").join(" · ")}</p>
        <p className="break-all font-mono text-xs">SHA-256 · {source.data.sha256}</p>
        <p>Current catalog matches for these input records and version. Bronze counts records linked to a raw file checksum.</p>
      </>}
      <div className="grid gap-3 sm:grid-cols-3">{(["bronze","silver","gold"] as const).map(layer =>
        <div className={panel} key={layer}><strong className="capitalize">{layer}</strong><p>{lineage ? lineage[layer].toLocaleString() + " records" : "Unavailable"}</p></div>)}</div>
      <button className={secondary} onClick={() => onRun(m.run_id)}>Training run · {m.run_id}</button><p>Registered as {title(m)}</p>
    </section>}
    {tab === "Files" && <section className={panel}>{run.notice}
      {run.data?.artifacts.map(file => <button key={file} className={secondary+" mr-2"} onClick={() => action.perform(async () => {await downloadFile(m.run_id,file); return "";})}><Download size={15}/>{file}</button>)}
      <a className={secondary} download={"model-v"+m.version+".json"} href={"data:application/json;charset=utf-8,"+encodeURIComponent(JSON.stringify({config:c,metrics:m.metrics,run_id:m.run_id},null,2))}>Configuration and metrics</a>
    </section>}
    {tab === "Inference" && (archived || c.runtime !== "cpu" ? <p>Choose an unarchived CPU model.</p> : <Inference model={m} records={source.data?.test ?? []}/>)}
    {tab === "Deployment" && <section className={panel}>
      <h2 className="font-semibold">{service.active ? "Running · v"+versions.find(v => v.id === service.active)?.version : "Stopped"}</h2>
      <p>Local CPU endpoint · one isolated worker per request · up to 1,000 rows per request</p>
      {active && <div className="flex gap-2"><button className={secondary} disabled={action.busy} onClick={() => change("stopped")}>Stop</button>
        <button className={secondary} disabled={action.busy} onClick={() => deploy(m)}>Redeploy</button></div>}
      {m.status === "approved" && <button className={secondary} disabled={action.busy} onClick={() => deploy(m)}>Start this version</button>}
      {!active && m.status !== "approved" && <p>Approve this version before deploying it.</p>}
      <p>All versions · {requests} requests · {service.errors ?? 0} failures · {requests ? ((service.seconds ?? 0)/requests).toFixed(2)+" s average response" : "No timings yet"}</p>
      {service.updated && <p>Last change {formatDate(service.updated)}</p>}
      <code className="block break-all">{url}</code>
      {active && <pre className="max-h-60 overflow-auto rounded bg-muted p-3 text-xs">{`import requests
row = ${JSON.stringify(Object.fromEntries(c.features.map(f => [f,0])),null,2)}
response = requests.post("${url}", json={"rows": [row]}, timeout=120)
response.raise_for_status()
print(response.json()["predictions"])`}</pre>}
    </section>}
  </>;
}

function Inference({model, records}: {model: Model; records: string[]}) {
  const [mode, choose] = useState("Test records");
  const [id, select] = useState("");
  const action = useAction();
  const run = useResource<Run>(id ? runPath(id) : "", working);
  const preview = useResource<Preview>(run.data?.status === "succeeded" ? runPath(id)+"/predictions" : "");
  const features = model.config.features;
  const header = features.map(name => '"' + name.replaceAll('"', '""') + '"').join(",");
  const pending = action.busy || (!!id && (!run.data || working(run.data)) && !run.notice);
  return <section className={panel}>
    <div className="flex flex-wrap gap-2">{["Test records","Manual input","CSV upload"].map(t =>
      <button key={t} className={mode === t ? button : secondary} disabled={pending} onClick={() => {choose(t); select("");}}>{t}</button>)}</div>
    <form key={mode} className="space-y-4" onSubmit={event => {
      event.preventDefault();
      const form = new FormData(event.currentTarget);
      select("");
      void action.perform(async () => {
        let body;
        if (mode === "CSV upload") {
          const file = form.get("file") as File;
          if (file.size > 1_800_000) throw Error("CSV exceeds 1.8 MB");
          body = {csv:await file.text()};
        } else if (mode === "Manual input") {
          body = {rows:[Object.fromEntries(form)]};
        } else body = {record_id:String(form.get("record") ?? "").trim()};
        const result = await ml<Run>("models/"+model.id+"/predict",body);
        select(result.id);
        return "";
      });
    }}>
      {mode === "Test records" && <label className="block">Test record ID · leave blank for the whole test split
        <input className={field+" mt-2 block w-full"} name="record" list="test-records"/><datalist id="test-records">{records.map(r => <option key={r} value={r}/>)}</datalist></label>}
      {mode === "Manual input" && <div className="grid max-h-80 gap-3 overflow-y-auto sm:grid-cols-2 lg:grid-cols-3">
        {features.map(f => <label key={f} className="break-all">{f}<input name={f} className={field+" mt-1 block w-full"} type="number" step="any" required/></label>)}</div>}
      {mode === "CSV upload" && <>
        <p>Include exactly these columns and up to 1,000 numeric rows.</p>
        <code className="block max-h-32 overflow-auto rounded bg-muted p-2">{header}</code>
        <a download="features.csv" className={secondary} href={"data:text/csv;charset=utf-8,"+encodeURIComponent(header+"\r\n")}>Download CSV template</a>
        <input aria-label="Feature CSV" name="file" type="file" accept=".csv" required className="block"/>
      </>}
      <button className={button} disabled={pending}>{pending ? "Predicting…" : "Run prediction"}</button>
    </form>
    {action.notice}{run.notice}{run.data?.error && <p role="alert">{run.data.error}</p>}{preview.notice}
    {preview.data && <>
      <div className="flex flex-wrap items-center justify-between gap-2">
        <p>Showing {preview.data.predictions.length} of {preview.data.total} predictions</p>
        <button className={secondary} onClick={() => action.perform(async () => {await downloadFile(id,"predictions.csv"); return "";})}>Download CSV</button>
      </div>
      <div className="max-h-80 overflow-auto"><table className="w-full text-left tabular-nums">
        <thead className="sticky top-0 bg-card"><tr><th>Record</th><th>Actual</th><th>Prediction</th><th>Confidence</th></tr></thead>
        <tbody>{preview.data.predictions.map((r,i) => <tr key={i} className="border-t border-border">
          <td className="py-2">{r.source_record_id}</td><td>{r.actual || "—"}</td><td>{r.prediction}</td>
          <td>{r.probability ? (Number(r.probability)*100).toFixed(1)+"%" : "—"}</td>
        </tr>)}</tbody>
      </table></div>
    </>}
  </section>;
}
