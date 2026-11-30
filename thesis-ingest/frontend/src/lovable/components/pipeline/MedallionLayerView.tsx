import { useEffect, useState } from "react";
import {
  Activity,
  ArrowRight,
  ArrowUpRight,
  ChevronLeft,
  Database,
  FileWarning,
  Gauge,
  Layers3,
  ListChecks,
  ShieldCheck,
  Waves,
} from "lucide-react";
import {
  apiUrl,
  fmt,
  formatBytes,
  formatDate,
  type LayerRecord,
  type Overview,
  type PageId,
} from "@/lib/pipeline-types";
import { LayerBadge, MetricCard, ModalityIcon, StateBadge } from "./StatusBadge";

export function MedallionLayerView({
  page,
  data,
  query,
  airflowError,
}: {
  page: PageId;
  data: Overview;
  query: string;
  airflowError: string;
}) {
  const [selectedDataset, setSelectedDataset] = useState("");
  const [layerRecords, setLayerRecords] = useState<LayerRecord[]>([]);
  const [loadingRecords, setLoadingRecords] = useState(false);
  const [layerError, setLayerError] = useState("");
  const [activeRecordId, setActiveRecordId] = useState("");
  const [compareMode, setCompareMode] = useState<"side" | "stack">("side");

  const layer = page.startsWith("Silver") ? "silver" : "gold";
  const q = query.toLowerCase();

  useEffect(() => {
    setSelectedDataset("");
    setLayerRecords([]);
    setActiveRecordId("");
  }, [page]);

  useEffect(() => {
    if (!selectedDataset) return;
    const controller = new AbortController();
    setLoadingRecords(true);
    setLayerError("");
    setLayerRecords([]);
    setActiveRecordId("");
    void fetch(apiUrl(`/api/layers/${layer}/datasets/${encodeURIComponent(selectedDataset)}?limit=250`), {
      signal: controller.signal,
    })
      .then(async (r) => {
        const j = await r.json();
        if (!r.ok) throw new Error(j.error || `Could not load ${layer} records from the API.`);
        const list: LayerRecord[] = j.records || [];
        setLayerRecords(list);
        setActiveRecordId(list[0]?.id ?? "");
      })
      .catch((error: unknown) => {
        if (controller.signal.aborted) return;
        setLayerRecords([]);
        setActiveRecordId("");
        setLayerError(error instanceof Error ? error.message : `Could not load ${layer} records from the API.`);
      })
      .finally(() => {
        if (!controller.signal.aborted) setLoadingRecords(false);
      });
    return () => controller.abort();
  }, [selectedDataset, layer]);

  if (page === "Settings") {
    const items = [
      { label: "Catalog database", value: data.config.catalog_configured ? "Connected" : "Missing CATALOG_DSN", ok: data.config.catalog_configured },
      { label: "Airflow REST API", value: data.config.airflow_api_url, ok: !airflowError },
      { label: "Airflow auth", value: data.config.airflow_auth_configured ? "Configured" : "Set AIRFLOW_PASSWORD", ok: data.config.airflow_auth_configured },
      { label: "Bronze storage root", value: data.config.bronze_root, ok: true },
    ];
    return (
      <div className="space-y-6">
        <section className="rounded-lg border border-border bg-card p-5">
          <div className="flex items-center justify-between">
            <div>
              <h2 className="text-sm font-semibold text-foreground">Connection status</h2>
              <p className="text-xs text-muted-foreground">Environment status read from the local Python API. Secrets are never exposed.</p>
            </div>
          </div>
          <div className="mt-4 grid gap-3 sm:grid-cols-2">
            {items.map((item) => (
              <div key={item.label} className="flex items-center gap-3 rounded-md border border-border bg-background p-3.5">
                <span className={`size-2.5 shrink-0 rounded-full ${item.ok ? "bg-status-success" : "bg-status-failed"}`} />
                <div className="min-w-0">
                  <div className="text-xs text-muted-foreground">{item.label}</div>
                  <div className="truncate font-mono text-xs font-medium text-foreground">{item.value}</div>
                </div>
              </div>
            ))}
          </div>
          <div className="mt-5 flex flex-wrap items-center justify-between gap-3 border-t border-border pt-4">
            <p className="max-w-xl text-xs text-muted-foreground">
              Local services: Python API on port 8000, Apache Airflow in Docker on port 8080, and OHIF viewer on port 3000.
            </p>
            <a
              href="https://airflow.apache.org/docs/apache-airflow/stable/stable-rest-api-ref.html"
              target="_blank"
              rel="noreferrer"
              className="inline-flex items-center gap-1.5 rounded-md border border-border bg-background px-3 py-1.5 text-xs font-medium hover:bg-muted"
            >
              Airflow API docs <ArrowUpRight className="size-3.5" />
            </a>
          </div>
        </section>
      </div>
    );
  }

  if (page === "Gold lineage") {
    const rows = data.lineage.filter((r) => r.dataset.toLowerCase().includes(q));
    return (
      <div className="space-y-6">
        <div className="grid items-center gap-3 sm:grid-cols-5">
          <div className="rounded-lg border border-border bg-card p-4 sm:col-span-1">
            <LayerBadge layer="Bronze" />
            <div className="mt-2 text-sm font-semibold">Raw immutable</div>
            <div className="text-xs text-muted-foreground">Verified source files</div>
          </div>
          <div className="hidden justify-center sm:flex"><ArrowRight className="size-4 text-muted-foreground" /></div>
          <div className="rounded-lg border border-border bg-card p-4 sm:col-span-1">
            <LayerBadge layer="Silver" />
            <div className="mt-2 text-sm font-semibold">Normalized</div>
            <div className="text-xs text-muted-foreground">Quality-gated records</div>
          </div>
          <div className="hidden justify-center sm:flex"><ArrowRight className="size-4 text-muted-foreground" /></div>
          <div className="rounded-lg border border-border bg-card p-4 sm:col-span-1">
            <LayerBadge layer="Gold" />
            <div className="mt-2 text-sm font-semibold">ML-ready</div>
            <div className="text-xs text-muted-foreground">Features & splits</div>
          </div>
        </div>

        <section className="overflow-hidden rounded-lg border border-border bg-card">
          <div className="border-b border-border px-4 py-3">
            <h2 className="text-sm font-semibold">Dataset lineage coverage ({rows.length})</h2>
          </div>
          <div className="overflow-x-auto">
            <table className="w-full text-left text-sm">
              <thead className="border-b border-border bg-muted/40 text-[11px] font-semibold uppercase tracking-wider text-muted-foreground">
                <tr>
                  <th className="px-4 py-2.5">Dataset</th>
                  <th className="px-4 py-2.5 text-right">Bronze</th>
                  <th className="px-4 py-2.5 text-right">Silver</th>
                  <th className="px-4 py-2.5 text-right">Gold</th>
                  <th className="px-4 py-2.5 text-right">ML Ready</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-border">
                {rows.map((r) => (
                  <tr key={r.dataset} className="hover:bg-muted/30">
                    <td className="px-4 py-3 font-mono text-xs font-semibold">{r.dataset}</td>
                    <td className="tabular-nums px-4 py-3 text-right font-mono text-xs">{fmt(r.bronze)}</td>
                    <td className="tabular-nums px-4 py-3 text-right font-mono text-xs">{fmt(r.silver)}</td>
                    <td className="tabular-nums px-4 py-3 text-right font-mono text-xs">{fmt(r.gold)}</td>
                    <td className="tabular-nums px-4 py-3 text-right font-mono text-xs font-semibold text-layer-gold">
                      {fmt(r.ml_ready)}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>
      </div>
    );
  }

  if (page === "Silver quality checks" || page === "Gold quality checks") {
    const rows = data.quality.filter(
      (item) => item.layer.toLowerCase() === layer && `${item.dataset} ${item.metric}`.toLowerCase().includes(q),
    );
    const totalObs = rows.reduce((a, r) => a + r.observations, 0);
    const totalPassed = rows.reduce((a, r) => a + r.passed, 0);
    const totalFailed = rows.reduce((a, r) => a + r.failed, 0);
    const passRate = totalObs ? Math.round((totalPassed / totalObs) * 100) : 0;

    return (
      <div className="space-y-6">
        <div className="grid gap-4 sm:grid-cols-2 xl:grid-cols-4">
          <MetricCard icon={Gauge} label="Observations" value={fmt(totalObs)} foot="Recorded metric checks" />
          <MetricCard icon={ShieldCheck} label="Passed" value={fmt(totalPassed)} foot="Met quality threshold" accent="gold" />
          <MetricCard icon={FileWarning} label="Failed" value={fmt(totalFailed)} foot="Requires inspection" accent="failed" />
          <MetricCard icon={Activity} label="Pass Rate" value={totalObs ? `${passRate}%` : "—"} foot="Overall validation rate" progress={passRate} />
        </div>
        <section className="overflow-hidden rounded-lg border border-border bg-card">
          <div className="border-b border-border px-4 py-3">
            <h2 className="text-sm font-semibold capitalize">{layer} quality checks ({rows.length})</h2>
          </div>
          <div className="overflow-x-auto">
            <table className="w-full text-left text-sm">
              <thead className="border-b border-border bg-muted/40 text-[11px] font-semibold uppercase tracking-wider text-muted-foreground">
                <tr>
                  <th className="px-4 py-2.5">Dataset</th>
                  <th className="px-4 py-2.5">Metric</th>
                  <th className="px-4 py-2.5 text-right">Observations</th>
                  <th className="px-4 py-2.5 text-right">Passed</th>
                  <th className="px-4 py-2.5 text-right">Failed</th>
                  <th className="px-4 py-2.5 text-right">Average</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-border">
                {rows.map((r, i) => (
                  <tr key={`${r.dataset}-${r.metric}-${i}`} className="hover:bg-muted/30">
                    <td className="px-4 py-3 font-mono text-xs">{r.dataset}</td>
                    <td className="px-4 py-3 font-mono text-xs font-medium text-foreground">{r.metric}</td>
                    <td className="tabular-nums px-4 py-3 text-right font-mono text-xs">{fmt(r.observations)}</td>
                    <td className="tabular-nums px-4 py-3 text-right font-mono text-xs text-status-success">{fmt(r.passed)}</td>
                    <td className="tabular-nums px-4 py-3 text-right font-mono text-xs text-status-failed">{fmt(r.failed)}</td>
                    <td className="tabular-nums px-4 py-3 text-right font-mono text-xs">
                      {r.average === null ? "—" : r.average.toFixed(4)}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>
      </div>
    );
  }

  if (page === "Silver processing runs" || page === "Gold processing runs") {
    const rows = data.processing.filter(
      (r) => r.layer.toLowerCase() === layer && `${r.dataset} ${r.status}`.toLowerCase().includes(q),
    );
    return (
      <div className="space-y-6">
        <div className="grid gap-4 sm:grid-cols-2 xl:grid-cols-4">
          <MetricCard icon={Layers3} label="Processing runs" value={fmt(rows.length)} foot={`${layer} jobs recorded`} />
          <MetricCard icon={ListChecks} label="Records processed" value={fmt(rows.reduce((a, r) => a + r.processed, 0))} foot="Across latest runs" accent="gold" />
          <MetricCard icon={FileWarning} label="Record failures" value={fmt(rows.reduce((a, r) => a + r.failed, 0))} foot="Dropped by quality gates" accent="failed" />
          <MetricCard icon={Activity} label="Succeeded" value={fmt(rows.filter((r) => r.status === "succeeded").length)} foot="Completed cleanly" />
        </div>
        <section className="overflow-hidden rounded-lg border border-border bg-card">
          <div className="border-b border-border px-4 py-3">
            <h2 className="text-sm font-semibold capitalize">{layer} processing runs ({rows.length})</h2>
          </div>
          <div className="overflow-x-auto">
            <table className="w-full text-left text-sm">
              <thead className="border-b border-border bg-muted/40 text-[11px] font-semibold uppercase tracking-wider text-muted-foreground">
                <tr>
                  <th className="px-4 py-2.5">Dataset</th>
                  <th className="px-4 py-2.5">Status</th>
                  <th className="px-4 py-2.5 text-right">Processed</th>
                  <th className="px-4 py-2.5 text-right">Failed</th>
                  <th className="px-4 py-2.5">Version</th>
                  <th className="px-4 py-2.5 text-right">Started</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-border">
                {rows.map((r, i) => (
                  <tr key={`${r.dataset}-${r.started}-${i}`} className="hover:bg-muted/30">
                    <td className="px-4 py-3 font-mono text-xs font-semibold">{r.dataset}</td>
                    <td className="px-4 py-3"><StateBadge state={r.status} /></td>
                    <td className="tabular-nums px-4 py-3 text-right font-mono text-xs">{fmt(r.processed)}</td>
                    <td className="tabular-nums px-4 py-3 text-right font-mono text-xs text-status-failed">{r.failed || "—"}</td>
                    <td className="px-4 py-3 font-mono text-xs text-muted-foreground">{r.version}</td>
                    <td className="px-4 py-3 text-right text-xs text-muted-foreground">{formatDate(r.started)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>
      </div>
    );
  }

  // Silver catalog / Gold catalog
  const counts = new Map(data.lineage.map((r) => [r.dataset, layer === "silver" ? r.silver : r.gold]));
  const datasets = data.datasets.filter(
    (d) => (counts.get(d.id) ?? 0) > 0 && `${d.name} ${d.id} ${d.modality}`.toLowerCase().includes(q),
  );
  const activeRecord = layerRecords.find((r) => r.id === activeRecordId);

  if (!selectedDataset) {
    return (
      <section className="rounded-lg border border-border bg-card">
        <div className="border-b border-border px-4 py-3">
          <h2 className="text-sm font-semibold capitalize">{layer} dataset catalog ({datasets.length})</h2>
          <p className="text-xs text-muted-foreground">Select a dataset to compare Bronze, Silver, and Gold artifacts.</p>
        </div>
        <div className="grid gap-3 p-4 sm:grid-cols-2 lg:grid-cols-3">
          {datasets.map((d) => (
            <button
              key={d.id}
              type="button"
              onClick={() => setSelectedDataset(d.id)}
              className="flex flex-col justify-between rounded-lg border border-border bg-background p-4 text-left transition-colors hover:border-primary/50 hover:bg-accent/40"
            >
              <div className="flex items-center justify-between">
                <ModalityIcon modality={d.modality} className="size-4 text-primary" />
                <LayerBadge layer={layer} />
              </div>
              <div className="mt-3">
                <div className="font-semibold text-foreground">{d.name}</div>
                <div className="mt-0.5 font-mono text-xs text-muted-foreground">{d.modality.toUpperCase()} · {d.version ?? "v1"}</div>
              </div>
              <div className="mt-4 flex items-center justify-between border-t border-border pt-3 font-mono text-xs text-muted-foreground">
                <span>{fmt(counts.get(d.id) ?? 0)} {layer}</span>
                <span>{formatBytes(d.bytes)}</span>
              </div>
            </button>
          ))}
        </div>
      </section>
    );
  }

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div className="flex items-center gap-3">
          <button
            type="button"
            onClick={() => setSelectedDataset("")}
            className="inline-flex items-center gap-1 rounded-md border border-border bg-card px-2.5 py-1.5 text-xs font-medium hover:bg-muted"
          >
            <ChevronLeft className="size-3.5" /> Datasets
          </button>
          <h2 className="text-sm font-semibold">
            {data.datasets.find((d) => d.id === selectedDataset)?.name ?? selectedDataset}
          </h2>
        </div>
        <div className="inline-flex rounded-md border border-border bg-card p-0.5 text-xs">
          <button
            type="button"
            onClick={() => setCompareMode("side")}
            className={`rounded px-2.5 py-1 font-medium ${compareMode === "side" ? "bg-primary text-primary-foreground" : "text-muted-foreground"}`}
          >
            Side by side
          </button>
          <button
            type="button"
            onClick={() => setCompareMode("stack")}
            className={`rounded px-2.5 py-1 font-medium ${compareMode === "stack" ? "bg-primary text-primary-foreground" : "text-muted-foreground"}`}
          >
            Stacked
          </button>
        </div>
      </div>

      <div className="grid gap-4 lg:grid-cols-12">
        <section className="overflow-hidden rounded-lg border border-border bg-card lg:col-span-4">
          <div className="border-b border-border px-3.5 py-2.5 text-xs font-semibold text-muted-foreground">
            Records ({layerRecords.length})
          </div>
          <div className="max-h-[420px] divide-y divide-border overflow-y-auto">
            {loadingRecords && <div className="p-4 text-xs text-muted-foreground">Loading records from the API…</div>}
            {layerRecords.map((rec) => (
              <button
                key={rec.id}
                type="button"
                onClick={() => setActiveRecordId(rec.id)}
                className={`flex w-full items-center justify-between px-3.5 py-2.5 text-left text-xs ${
                  activeRecordId === rec.id ? "bg-accent font-semibold text-accent-foreground" : "hover:bg-muted/40"
                }`}
              >
                <span className="font-mono">{rec.id}</span>
                <span className="text-muted-foreground">{rec.version}</span>
              </button>
            ))}
            {layerError && <div role="alert" className="p-4 text-xs text-status-failed">{layerError}</div>}
            {!loadingRecords && !layerError && layerRecords.length === 0 && (
              <div className="p-4 text-xs text-muted-foreground">No records were returned by the API for this layer.</div>
            )}
          </div>
        </section>

        <section className="rounded-lg border border-border bg-card p-4 lg:col-span-8">
          {activeRecord ? (
            <div className={`grid gap-3 ${compareMode === "side" ? "md:grid-cols-3" : "grid-cols-1"}`}>
              {(
                [
                  ["bronze", "Raw source", activeRecord.bronze_uri, Database],
                  ["silver", "Normalized", activeRecord.silver_uri, Waves],
                  ["gold", "ML-ready", activeRecord.gold_image_uri ?? activeRecord.gold_uri, Layers3],
                ] as const
              ).map(([stage, label, uri, Icon]) => (
                <div key={stage} className="rounded-md border border-border bg-background p-3.5">
                  <div className="flex items-center justify-between">
                    <LayerBadge layer={stage} />
                    <Icon className="size-3.5 text-muted-foreground" />
                  </div>
                  <div className="mt-2 text-xs font-semibold text-foreground">{label}</div>
                  <div className="mt-1 break-all font-mono text-[11px] text-muted-foreground">
                    {uri ?? "Not generated"}
                  </div>
                </div>
              ))}
            </div>
          ) : (
            <div className="py-12 text-center text-sm text-muted-foreground">Select a record to compare layers.</div>
          )}
        </section>
      </div>
    </div>
  );
}
