import "./OverviewView.css";
import { ArrowRight, Database, Download, FileText, Layers3, Link2, RefreshCw, Waves } from "lucide-react";
import { fmt, formatBytes, formatDate, type Overview, type PageId } from "@/lib/pipeline-types";
import { MetricCard, StateBadge } from "./StatusBadge";

export function OverviewView({
  data,
  query,
  refreshing,
  shareNotice,
  onRefresh,
  onExport,
  onShare,
  onNavigate,
}: {
  data: Overview;
  query: string;
  refreshing: boolean;
  shareNotice: string;
  onRefresh: () => void;
  onExport: () => void;
  onShare: () => void;
  onNavigate: (page: PageId) => void;
}) {
  const totalRecords = data.datasets.reduce((sum, d) => sum + d.records, 0);
  const totalFiles = data.datasets.reduce((sum, d) => sum + d.files, 0);
  const totalBytes = data.datasets.reduce((sum, d) => sum + d.bytes, 0);
  const totalBronze = data.lineage.reduce((sum, r) => sum + r.bronze, 0);
  const totalSilver = data.lineage.reduce((sum, r) => sum + r.silver, 0);
  const totalMlReady = data.lineage.reduce((sum, r) => sum + r.ml_ready, 0);

  const silverPct = totalBronze ? Math.round((totalSilver / totalBronze) * 100) : 0;
  const mlPct = totalBronze ? Math.round((totalMlReady / totalBronze) * 100) : 0;

  const q = query.toLowerCase();
  const filteredLineage = data.lineage.filter((r) => {
    const name = data.datasets.find((d) => d.id === r.dataset)?.name ?? r.dataset;
    return `${r.dataset} ${name}`.toLowerCase().includes(q);
  });
  const filteredRuns = data.runs
    .filter((r) => `${r.dataset} ${r.status} ${r.id}`.toLowerCase().includes(q))
    .slice(0, 12);

  return (
    <div className="overview flex h-full min-h-0 flex-col gap-2 overflow-hidden sm:gap-3">
      <div className="overview-heading flex shrink-0 flex-col gap-2 sm:flex-row sm:items-end sm:justify-between sm:gap-4">
        <div>
          <p className="font-mono text-xs font-medium uppercase tracking-wider text-primary">
            Multimodal Data Overview
          </p>
          <h1 className="mt-1 text-2xl font-semibold tracking-tight text-foreground">
            Ingestion at a glance
          </h1>
          <p className="mt-1 text-sm text-muted-foreground">
            Catalog coverage across Bronze, Silver, and Gold biomedical processing stages.
          </p>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          <button
            type="button"
            onClick={onExport}
            className="inline-flex items-center gap-1.5 rounded-md border border-border bg-card px-3 py-1.5 text-xs font-medium text-foreground transition-colors hover:bg-muted"
          >
            <Download className="size-3.5" />
            <span className="max-sm:sr-only">Export CSV</span>
          </button>
          <button
            type="button"
            onClick={onShare}
            className="inline-flex items-center gap-1.5 rounded-md border border-border bg-card px-3 py-1.5 text-xs font-medium text-foreground transition-colors hover:bg-muted"
          >
            <Link2 className="size-3.5" />
            <span className="max-sm:sr-only">{shareNotice || "Share"}</span>
          </button>
          <button
            type="button"
            onClick={onRefresh}
            disabled={refreshing}
            className="inline-flex items-center gap-1.5 rounded-md bg-primary px-3 py-1.5 text-xs font-medium text-primary-foreground transition-opacity hover:opacity-90 disabled:opacity-60"
          >
            <RefreshCw className={`size-3.5 ${refreshing ? "animate-spin" : ""}`} />
            <span className="max-sm:sr-only">{refreshing ? "Syncing…" : "Refresh"}</span>
          </button>
        </div>
      </div>

      <div className="overview-metrics grid shrink-0 grid-cols-2 gap-2 sm:gap-3 md:grid-cols-4">
        <MetricCard
          icon={Database}
          label="Records Ingested"
          value={fmt(totalRecords)}
          foot={`${data.datasets.length} registered biomedical datasets`}
          accent="primary"
          progress={100}
          compact
        />
        <MetricCard
          icon={FileText}
          label="Bronze Files"
          value={fmt(totalFiles)}
          foot={`${formatBytes(totalBytes)} raw storage catalogued`}
          accent="bronze"
          progress={100}
          compact
        />
        <MetricCard
          icon={Waves}
          label="Silver Records"
          value={fmt(totalSilver)}
          foot={`${silverPct}% of Bronze validated & normalized`}
          accent="silver"
          progress={silverPct}
          compact
        />
        <MetricCard
          icon={Layers3}
          label="Gold · ML Ready"
          value={fmt(totalMlReady)}
          foot={`${mlPct}% promoted to curated feature sets`}
          accent="gold"
          progress={mlPct}
          compact
        />
      </div>

      <div className="overview-tables grid min-h-0 flex-1 grid-rows-2 gap-2 md:grid-cols-12 md:grid-rows-1 xl:gap-4">
        <section className="flex h-full min-h-0 flex-col overflow-hidden rounded-lg border border-border bg-card md:col-span-7">
          <div className="flex items-center justify-between border-b border-border px-4 py-3">
            <div>
              <h2 className="text-sm font-semibold text-foreground">Layer coverage</h2>
              <p className="text-xs text-muted-foreground">
                Record promotion from raw Bronze through ML-ready Gold
              </p>
            </div>
            <span className="font-mono text-xs text-muted-foreground">
              {filteredLineage.length} datasets
            </span>
          </div>
          <div className="min-h-0 flex-1 overflow-auto overscroll-contain">
            <table className="w-full text-left text-sm">
              <thead className="sticky top-0 z-10 border-b border-border bg-muted text-[11px] font-semibold uppercase tracking-wider text-muted-foreground">
                <tr>
                  <th className="px-4 py-2.5">Dataset</th>
                  <th className="px-4 py-2.5 text-right">Bronze</th>
                  <th className="px-4 py-2.5 text-right">Silver</th>
                  <th className="px-4 py-2.5 text-right">Gold</th>
                  <th className="px-4 py-2.5 text-right">ML Ready</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-border">
                {filteredLineage.map((row) => {
                  const ds = data.datasets.find((d) => d.id === row.dataset);
                  const pct = row.bronze ? Math.round((row.ml_ready / row.bronze) * 100) : 0;
                  return (
                    <tr key={row.dataset} className="hover:bg-muted/30">
                      <td className="px-4 py-3">
                        <div className="font-medium text-foreground">{ds?.name ?? row.dataset}</div>
                        <div className="mt-1 flex items-center gap-2">
                          <div className="h-1 w-24 overflow-hidden rounded-full bg-muted">
                            <div className="h-full rounded-full bg-layer-gold" style={{ width: `${pct}%` }} />
                          </div>
                          <span className="font-mono text-[11px] text-muted-foreground">{pct}%</span>
                        </div>
                      </td>
                      <td className="tabular-nums px-4 py-3 text-right font-mono text-xs text-muted-foreground">
                        {fmt(row.bronze)}
                      </td>
                      <td className="tabular-nums px-4 py-3 text-right font-mono text-xs text-muted-foreground">
                        {fmt(row.silver)}
                      </td>
                      <td className="tabular-nums px-4 py-3 text-right font-mono text-xs text-muted-foreground">
                        {fmt(row.gold)}
                      </td>
                      <td className="tabular-nums px-4 py-3 text-right font-mono text-xs font-semibold text-layer-gold">
                        {fmt(row.ml_ready)}
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
            {!filteredLineage.length && (
              <div className="px-4 py-10 text-center text-sm text-muted-foreground">
                No layer coverage matches your filter.
              </div>
            )}
          </div>
        </section>

        <section className="flex h-full min-h-0 flex-col overflow-hidden rounded-lg border border-border bg-card md:col-span-5">
          <div className="flex items-center justify-between border-b border-border px-4 py-3">
            <div>
              <h2 className="text-sm font-semibold text-foreground">Recent ingestion</h2>
              <p className="text-xs text-muted-foreground">Latest catalog runs and outcomes</p>
            </div>
            <button
              type="button"
              onClick={() => onNavigate("Catalog run history")}
              className="inline-flex items-center gap-1 text-xs font-medium text-primary hover:underline"
            >
              All runs
              <ArrowRight className="size-3.5" />
            </button>
          </div>
          <div className="min-h-0 flex-1 overflow-auto overscroll-contain">
            <table className="w-full text-left text-sm">
              <thead className="sticky top-0 z-10 border-b border-border bg-muted text-[11px] font-semibold uppercase tracking-wider text-muted-foreground">
                <tr>
                  <th className="px-4 py-2.5">Dataset</th>
                  <th className="px-4 py-2.5">State</th>
                  <th className="px-4 py-2.5 text-right">Files</th>
                  <th className="px-4 py-2.5 text-right">Started</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-border">
                {filteredRuns.map((run) => {
                  const ds = data.datasets.find((d) => d.id === run.dataset);
                  return (
                    <tr key={run.id} className="hover:bg-muted/30">
                      <td className="px-4 py-3 font-medium text-foreground">
                        {ds?.name ?? run.dataset}
                      </td>
                      <td className="px-4 py-3">
                        <StateBadge state={run.status} />
                      </td>
                      <td className="tabular-nums px-4 py-3 text-right font-mono text-xs text-foreground">
                        {fmt(run.ingested)}
                      </td>
                      <td className="px-4 py-3 text-right text-xs text-muted-foreground">
                        {formatDate(run.started)}
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
            {!filteredRuns.length && (
              <div className="px-4 py-10 text-center text-sm text-muted-foreground">
                No ingestion runs recorded.
              </div>
            )}
          </div>
        </section>
      </div>
    </div>
  );
}
