import { useEffect, useState } from "react";
import { Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { apiUrl, fmt, type LayerRecord, type SignalData } from "@/lib/pipeline-types";

type Preview = { segments: number } & (
  | (SignalData & { total: number })
  | { columns: string[]; rows: string[][]; more: boolean; name: string }
);

export function LayerPreview({ layer, dataset, record }: {
  layer: "silver" | "gold"; dataset: string; record: LayerRecord;
}) {
  const [segment, setSegment] = useState(0);
  const [preview, setPreview] = useState<Preview>();
  const [error, setError] = useState("");
  const silver = layer === "silver";
  const image = silver ? record.silver_uri?.endsWith(".png") && record.silver_uri : record.gold_image_uri;
  const query = new URLSearchParams({ dataset, segment: String(segment) });
  query.set(silver ? "record" : "uri", silver ? record.id : record.gold_uri ?? "");
  const url = apiUrl(`/api/preview/${silver ? "layer-signal" : "features"}?${query}`);

  useEffect(() => {
    if (silver && image) return;
    const controller = new AbortController();
    setError("");
    setPreview(undefined);
    fetch(url, { signal: controller.signal }).then(async response => {
      const result = await response.json();
      if (!response.ok) throw new Error(result.error || "Preview unavailable");
      if (!controller.signal.aborted) setPreview(result);
    }).catch(err => {
      if (!controller.signal.aborted) setError(err.message);
    });
    return () => controller.abort();
  }, [url, silver, image]);

  const metadata = record.metadata;
  const [windowIndex, setWindowIndex] = useState(0);
  return <div className="mb-5 min-w-0 space-y-3">
    <div className="flex flex-wrap items-center gap-2">
      <h3 className="mr-auto text-sm font-semibold">{silver ? "Cleaned data" : "ML features"}</h3>
      <span className="rounded bg-muted px-2 py-1 text-xs">{record.version}</span>
      {record.split && <span className="rounded bg-accent px-2 py-1 text-xs capitalize">{record.split}</span>}
      {preview && preview.segments > 1 && <select aria-label="Signal segment" className="rounded border bg-background p-1 text-xs"
        value={segment} onChange={event => { setWindowIndex(0); setSegment(Number(event.target.value)); }}>
        {Array.from({ length: preview.segments }, (_, i) => <option key={i} value={i}>
          {silver ? "Signal" : "Feature set"} {i + 1} of {preview.segments}
        </option>)}
      </select>}
    </div>
    {image && <img className="mx-auto max-h-96 object-contain" alt={silver ? "Cleaned image" : "Model input"}
      src={apiUrl("/api/preview/layer-file?" + new URLSearchParams({ layer, dataset, uri: image }))} />}
    {error ? <p role="alert" className="text-sm text-status-failed">{error}</p> :
      !preview ? !(silver && image) && <p className="text-xs text-muted-foreground">Loading preview…</p> :
      "samples" in preview ? <>
        <p className="text-xs text-muted-foreground">{preview.channels[0]} · {preview.sampling_rate} Hz · First {fmt(preview.samples.length)} of {fmt(preview.total)} samples</p>
        <div className="h-64 min-w-0" aria-label="Cleaned waveform">
          <ResponsiveContainer width="100%" height="100%">
            <LineChart data={preview.samples} margin={{ top: 8, right: 16, bottom: 14 }}>
              <XAxis dataKey="t" type="number" domain={["dataMin", "dataMax"]} tick={{ fontSize: 11 }}
                label={{ value: "Time (s)", position: "insideBottom", offset: -10, fontSize: 11 }} />
              <YAxis width={65} tick={{ fontSize: 11 }} domain={["auto", "auto"]} tickFormatter={v => String(+Number(v).toPrecision(4))} />
              <Tooltip labelFormatter={v => Number(v).toFixed(4) + " s"} contentStyle={{ background: "var(--card)", fontSize: 12 }} />
              <Line dataKey={preview.channels[0]} stroke="#3979e8" strokeWidth={1.5} dot={false} isAnimationActive={false} />
            </LineChart>
          </ResponsiveContainer>
        </div>
        <details className="text-xs"><summary className="cursor-pointer">First 20 samples</summary>
          <table className="mt-2 w-full text-left font-mono"><thead><tr><th>Time (s)</th><th>{preview.channels[0]}</th></tr></thead>
            <tbody>{preview.samples.slice(0,20).map((sample,i) => <tr key={i}><td>{sample.t}</td><td>{sample[preview.channels[0]]}</td></tr>)}</tbody>
          </table>
        </details>
      </> : <>
        <p className="text-xs text-muted-foreground">{preview.name.replaceAll("_"," ")} · {preview.columns.length} columns · {preview.more ? "First 50 rows" : preview.rows.length + " rows"}</p>
        {preview.rows.length > 0 && <>
          <label className="flex items-center gap-2 text-xs font-medium">
            Feature values
            <select className="rounded border bg-background p-1" value={windowIndex} onChange={event => setWindowIndex(Number(event.target.value))}>
              {preview.rows.map((_, i) => <option value={i} key={i}>Row {i+1}</option>)}
            </select>
          </label>
          <dl className="grid max-h-60 grid-cols-2 gap-2 overflow-auto xl:grid-cols-3">
            {preview.columns.map((name, i) => !["source_record_id","window_index","start_s","end_s","n_samples","sampling_rate_hz"].includes(name) &&
              <div key={i} className="rounded border border-border bg-muted/30 p-2">
                <dt className="break-all text-xs text-muted-foreground">{name.replaceAll("_", " ")}</dt>
                <dd className="break-all font-mono text-sm">{preview.rows[windowIndex]?.[i] || "—"}</dd>
              </div>)}
          </dl>
        </>}
        <div className="max-h-80 overflow-auto rounded-md border border-border">
          <table className="w-full whitespace-nowrap text-left text-xs">
            <thead className="sticky top-0 bg-muted"><tr>{preview.columns.map((column,i) =>
              <th className="px-3 py-2" key={i}>{column}</th>)}</tr></thead>
            <tbody>{preview.rows.map((row,i) => <tr className="border-t border-border hover:bg-muted/50" key={i}>
              {row.map((cell,j) => <td key={j} className="px-3 py-2 font-mono" title={cell}>
                {cell === "" ? "—" : /^-?\d+\.\d{7,}$/.test(cell) ? Number(cell).toPrecision(6) : cell}
              </td>)}
            </tr>)}</tbody>
          </table>
        </div>
      </>}
    {metadata?.qc_status && <p className="text-xs text-muted-foreground">Quality check · {metadata.qc_status} {metadata.qc_flags?.map(flag => flag.replaceAll("_"," ")).join(", ")}</p>}
  </div>;
}
