import { useEffect, useState, type FormEvent } from "react";
import { ChevronLeft, ChevronRight, RotateCw, Tag } from "lucide-react";
import { ml } from "@/lib/ml";

type Dataset = { id: string; version: string; name: string };
type Scheme = { id: string; name: string; values: string[]; created_at: string };
type RecordRow = { id: string; split: string; label: string | null; preview: Record<string, unknown> };
type LabelData = { schemes: Scheme[]; selected: string; total: number; labeled: number; offset: number; limit: number; records: RecordRow[] };

const panel = "space-y-4 rounded-lg border border-border bg-card p-4";
const field = "rounded-md border border-border bg-background px-3 py-2 text-sm";
const button = "inline-flex items-center gap-1 rounded-md border border-border px-3 py-2 text-xs font-medium hover:bg-muted disabled:opacity-50";

export function DataLabeling({ dataset }: { dataset: Dataset }) {
  const [target, setTarget] = useState("");
  const [data, setData] = useState<LabelData>();
  const [name, setName] = useState("");
  const [choices, setChoices] = useState("");
  const [search, setSearch] = useState("");
  const [offset, setOffset] = useState(0);
  const [busy, setBusy] = useState(false);
  const [busyRecord, setBusyRecord] = useState("");
  const [error, setError] = useState("");
  const [notice, setNotice] = useState("");

  async function refresh(nextTarget = target) {
    setError("");
    try {
      const query = new URLSearchParams({ dataset: dataset.id, version: dataset.version, target: nextTarget, offset: String(offset), limit: "50", q: search });
      const result = await ml<LabelData>("labels?" + query);
      setData(result);
      if (!nextTarget && result.selected) setTarget(result.selected);
    } catch (e) { setError(e instanceof Error ? e.message : String(e)); }
  }

  useEffect(() => { void refresh(target); }, [dataset.id, dataset.version, target, offset, search]);

  async function createScheme(e: FormEvent) {
    e.preventDefault(); setBusy(true); setError(""); setNotice("");
    try {
      const result = await ml<Scheme>("labels/schemes", {
        dataset: dataset.id, version: dataset.version, name: name.trim(),
        values: choices.split(",").map(value => value.trim()).filter(Boolean),
      });
      setName(""); setChoices(""); setTarget(result.name); setOffset(0);
      setNotice(`Created target “${result.name}”.`);
    } catch (e) { setError(e instanceof Error ? e.message : String(e)); }
    finally { setBusy(false); }
  }

  async function assign(record: RecordRow, value: string) {
    if (!data || !target || !value) return;
    const scheme = data.schemes.find(item => item.name === target);
    if (!scheme) return;
    setBusyRecord(record.id); setError(""); setNotice("");
    try {
      await ml("labels/assign", { scheme_id: scheme.id, record_id: record.id, value });
      setNotice(`Saved ${record.id} as ${value}.`);
      await refresh(target);
    } catch (e) { setError(e instanceof Error ? e.message : String(e)); }
    finally { setBusyRecord(""); }
  }

  return <div className="space-y-4">
    <header className="flex flex-wrap items-end justify-between gap-3">
      <div><h2 className="text-lg font-semibold">Data Labeling</h2>
        <p className="text-xs text-muted-foreground">Create record-level targets for {dataset.name} · {dataset.version}. Saved labels become targets in Model Builder.</p></div>
      {data && <div className="rounded-md border border-border bg-card px-3 py-2 text-xs tabular-nums">{data.labeled} / {data.total} labeled</div>}
    </header>
    <section className={panel}>
      <div className="flex flex-wrap items-end gap-3">
        <label className="grid gap-1 text-xs">Label target
          <select className={field} value={target} onChange={e => { setOffset(0); setTarget(e.target.value); }}>
            <option value="">Choose or create a target</option>
            {data?.schemes.map(scheme => <option key={scheme.id} value={scheme.name}>{scheme.name} · {scheme.values.join(" / ")}</option>)}
          </select>
        </label>
        <label className="grid gap-1 text-xs">Find record
          <input className={field} value={search} onChange={e => { setSearch(e.target.value); setOffset(0); }} placeholder="Record ID" />
        </label>
        <button type="button" className={button} onClick={() => void refresh()}><RotateCw className="size-3.5" />Refresh</button>
      </div>
      <p className="text-xs text-muted-foreground">Each label applies to all feature windows for its record and keeps the existing train, validation, or test split.</p>
    </section>
    <details className={panel} open={!data?.schemes.length}>
      <summary className="cursor-pointer font-semibold">Create a label target</summary>
      <form className="space-y-3" onSubmit={createScheme}>
        <p className="text-xs text-muted-foreground">Use a column name such as <code>quality_label</code> and comma-separated categories.</p>
        <div className="grid gap-3 sm:grid-cols-2">
          <label className="grid gap-1 text-xs">Target column<input className={field} required value={name} onChange={e => setName(e.target.value)} placeholder="quality_label" /></label>
          <label className="grid gap-1 text-xs">Allowed labels<input className={field} required value={choices} onChange={e => setChoices(e.target.value)} placeholder="normal, low_quality" /></label>
        </div>
        <button className={button} disabled={busy}><Tag className="size-3.5" />Create target</button>
      </form>
    </details>
    {data && data.schemes.length > 0 && target && <section className="overflow-hidden rounded-lg border border-border bg-card">
      <div className="overflow-auto">
        <table className="w-full min-w-[760px] text-left text-sm">
          <thead className="sticky top-0 z-10 border-b border-border bg-muted/90 text-xs">
            <tr><th className="p-3">Record</th><th className="p-3">Split</th><th className="p-3">Feature preview</th><th className="p-3">{target}</th></tr>
          </thead>
          <tbody className="divide-y divide-border">
            {data.records.map(record => <tr key={record.id} className="hover:bg-muted/30">
              <td className="p-3 font-mono text-xs">{record.id}</td>
              <td className="p-3"><span className="rounded bg-muted px-2 py-1 text-xs capitalize">{record.split}</span></td>
              <td className="max-w-[360px] truncate p-3 font-mono text-xs text-muted-foreground">{Object.entries(record.preview).map(([key, value]) => `${key}: ${value ?? "—"}`).join(" · ")}</td>
              <td className="p-3"><select aria-label={`Label ${record.id}`} className={field} disabled={busyRecord === record.id}
                value={record.label ?? ""} onChange={e => void assign(record, e.target.value)}>
                <option value="">Unlabeled</option>{data.schemes.find(item => item.name === target)?.values.map(value => <option key={value}>{value}</option>)}
              </select></td>
            </tr>)}
          </tbody>
        </table>
      </div>
      {!data.records.length && <p className="p-4 text-sm text-muted-foreground">No records match this search.</p>}
      <footer className="flex items-center justify-between border-t border-border p-3 text-xs">
        <span>{data.total ? `${offset + 1}–${Math.min(offset + data.limit, data.total)} of ${data.total}` : "0 records"}</span>
        <div className="flex gap-2"><button className={button} disabled={offset === 0} onClick={() => setOffset(Math.max(0, offset - data.limit))}><ChevronLeft className="size-3.5" />Previous</button>
          <button className={button} disabled={offset + data.limit >= data.total} onClick={() => setOffset(offset + data.limit)}>Next<ChevronRight className="size-3.5" /></button></div>
      </footer>
    </section>}
    {notice && <p role="status" className="text-xs">{notice}</p>}
    {error && <p role="alert" className="text-xs text-status-failed">{error}</p>}
  </div>;
}
