import { Fragment, useEffect, useState } from "react";
import { ArrowRight, ExternalLink, Loader2, Play, RefreshCw } from "lucide-react";
import {
  fmt,
  formatDate,
  type AirflowRun,
  type AirflowTask,
  type Overview,
  type PageId,
  type SilverDataset,
} from "@/lib/pipeline-types";
import { StateBadge } from "./StatusBadge";

function getPipelineStages(kind: "ingestion" | "silver" | "gold", dataset: string): [string, string][] {
  const modality = dataset === "nih_cxr14" ? "image" : ["circor", "icbhi"].includes(dataset) ? "audio" : "ppg";
  const key = `${modality}_${dataset}`;
  if (kind === "ingestion") return [
    [`select_${key}`, "Select dataset"], [`validate_${key}`, "Validate source"],
    [`prepare_source_${key}`, "Prepare metadata"], [`ingest_${key}`, "Download & catalog"],
    [`reconcile_bronze_${key}`, "Reconcile Bronze"],
  ];
  if (kind === "silver") return [
    [`select_${key}`, "Select dataset"], [`discover_bronze_${key}`, "Discover Bronze"],
    [`transform_quality_gate_and_promote_${modality === "ppg" ? "signal" : modality}_${key}`, "Quality gate & normalize"],
    [`reconcile_silver_${key}`, "Reconcile Silver"],
  ];
  const goldTask = modality === "ppg"
    ? "build_signal_features_labels_and_splits"
    : modality === "audio"
      ? "build_audio_features_labels_and_splits"
      : "build_image_model_input_labels_and_splits";
  return [
    [`select_${key}`, "Select dataset"], [`discover_silver_${key}`, "Discover Silver"],
    [`${goldTask}_${key}`, "Build ML features"],
    [`register_gold_${key}`, "Verify & register Gold"], [`reconcile_gold_${key}`, "Reconcile Gold"],
  ];
}

function PipelineProgress({ data, pipelineDagId, pipelineRunId, pipelineRunDataset, pipelineRunKind, pipelineTasks, pipelineTaskError, onTaskRefresh }: {
  data: Overview; pipelineDagId: string; pipelineRunId: string; pipelineRunDataset: string;
  pipelineRunKind: "ingestion" | "silver" | "gold"; pipelineTasks: AirflowTask[];
  pipelineTaskError: string; onTaskRefresh: () => void;
}) {
  const isCustomDag = pipelineDagId !== `thesis_${pipelineRunKind}`;
  const stages = (pipelineRunDataset === "all" || isCustomDag) && pipelineTasks.length
    ? pipelineTasks.map((task) => [task.task_id, task.task_id.replaceAll("_", " ")] as [string, string])
    : getPipelineStages(pipelineRunKind, pipelineRunDataset);
  const airflowBase = data.config.airflow_api_url.replace(/\/api\/v\d+\/?$/, "");
  return <section className="max-h-[45dvh] shrink-0 overflow-auto rounded-lg border border-border bg-card p-5">
    <div className="flex flex-wrap items-center justify-between gap-2">
      <div><h3 className="text-sm font-semibold text-foreground">Pipeline graph · <span className="font-mono text-primary">{pipelineDagId}</span></h3><p className="font-mono text-xs text-muted-foreground">{pipelineRunId}</p></div>
      <div className="flex items-center gap-2">
        <button type="button" onClick={onTaskRefresh} className="inline-flex items-center gap-1.5 rounded-md border border-border bg-background px-2.5 py-1.5 text-xs font-medium hover:bg-muted"><RefreshCw className="size-3.5" />Refresh tasks</button>
        <a href={`${airflowBase}/dags/${pipelineDagId}/grid?dag_run_id=${encodeURIComponent(pipelineRunId)}`} target="_blank" rel="noreferrer" className="inline-flex items-center gap-1.5 rounded-md border border-border bg-background px-2.5 py-1.5 text-xs font-medium hover:bg-muted"><ExternalLink className="size-3.5" />Airflow UI</a>
      </div>
    </div>
    {pipelineTaskError && <div role="alert" className="mt-4 rounded-md border border-status-failed/25 bg-status-failed/10 px-3 py-2 text-xs text-status-failed">{pipelineTaskError}</div>}
    {!pipelineTasks.length && !pipelineTaskError && <p className="mt-4 text-xs text-muted-foreground">Loading task states from Airflow…</p>}
    <div className="mt-5 flex flex-wrap items-center gap-2">{stages.map(([taskId, label], idx) => {
      const task = pipelineTasks.find((item) => item.task_id === taskId);
      return <Fragment key={taskId}><div className="min-w-[140px] flex-1 rounded-md border border-border bg-background p-3"><StateBadge state={task?.state ?? "queued"} /><div className="mt-2 text-xs font-semibold text-foreground">{label}</div><div className="mt-0.5 truncate font-mono text-[10px] text-muted-foreground">{taskId}</div></div>{idx < stages.length - 1 && <ArrowRight className="hidden size-4 shrink-0 text-muted-foreground sm:block" />}</Fragment>;
    })}</div>
  </section>;
}

const ACTIVE_STATES = ["queued", "running", "restarting", "deferred", "up_for_retry"];

export function PipelinesView({
  page,
  data,
  query,
  selected,
  setSelected,
  airflowRuns,
  airflowError,
  silverRegistry,
  ingestionDags,
  silverError,
  busy,
  notice,
  pipelineRunId,
  pipelineDagId,
  pipelineRunDataset,
  pipelineRunKind,
  pipelineTasks,
  pipelineTaskError,
  onSelectRun,
  onTrigger,
  onTaskRefresh,
}: {
  page: PageId;
  data: Overview;
  query: string;
  selected: string;
  setSelected: (id: string) => void;
  airflowRuns: AirflowRun[];
  airflowError: string;
  silverRegistry: SilverDataset[];
  ingestionDags: { dag_id: string; description?: string | null }[];
  silverError: string;
  busy: boolean;
  notice: string;
  pipelineRunId: string;
  pipelineDagId: string;
  pipelineRunDataset: string;
  pipelineRunKind: "ingestion" | "silver" | "gold";
  pipelineTasks: AirflowTask[];
  pipelineTaskError: string;
  onSelectRun: (run: AirflowRun) => void;
  onTrigger: (
    dataset: string,
    pipeline: "ingestion" | "silver" | "gold",
    executor: "local" | "spark",
    sparkMaster: string,
    sparkDriverHost: string,
    ingestionDagId?: string,
  ) => void;
  onTaskRefresh: () => void;
}) {
  const [pipelineKind, setPipelineKind] = useState<"ingestion" | "silver" | "gold">("ingestion");
  const [executor, setExecutor] = useState<"local" | "spark">("local");
  const [sparkMaster, setSparkMaster] = useState(data.config.spark_master || "spark://spark-master:7077");
  const [sparkDriverHost, setSparkDriverHost] = useState(data.config.spark_driver_host || "");
  const [ingestionDagId, setIngestionDagId] = useState("thesis_ingestion");
  useEffect(() => {
    if (pipelineKind !== "ingestion" || !ingestionDags.length) return;
    setIngestionDagId((current) => ingestionDags.some((dag) => dag.dag_id === current) ? current : ingestionDags[0].dag_id);
  }, [ingestionDags, pipelineKind]);

  const q = query.toLowerCase();
  const activeRuns = airflowRuns.filter((r) => ACTIVE_STATES.includes(r.state.toLowerCase()));
  const filteredAirflow = airflowRuns.filter((r) =>
    `${r.dag_id} ${r.dag_run_id} ${r.state} ${JSON.stringify(r.conf)}`.toLowerCase().includes(q),
  );
  const filteredRuns = data.runs.filter((r) =>
    `${r.dataset} ${r.status} ${r.id}`.toLowerCase().includes(q),
  );
  const filteredFailures = data.failures.filter((f) =>
    `${f.dataset} ${f.error} ${f.url ?? ""}`.toLowerCase().includes(q),
  );

  const triggerDatasets = pipelineKind === "silver"
    ? silverRegistry.map((d) => ({ id: d.dataset_id, name: d.display_name, modality: d.modality }))
    : data.datasets;

  if (page === "Running pipelines") {
    return (<div className="h-full">
      <section className="flex h-full flex-col overflow-auto rounded-lg border border-border bg-card">
        <div className="flex items-center justify-between border-b border-border px-4 py-3">
          <div>
            <h2 className="text-sm font-semibold text-foreground">
              Active runs <span className="ml-1 font-mono text-muted-foreground">({activeRuns.length})</span>
            </h2>
            <p className="text-xs text-muted-foreground">Queued or executing Airflow DAG runs</p>
          </div>
          <span className="font-mono text-xs text-muted-foreground">Airflow live status</span>
        </div>
        {airflowError && (
          <div className="border-b border-border bg-status-failed/10 px-4 py-2.5 text-xs text-status-failed">
            {airflowError}
          </div>
        )}
        <div className="min-h-0 flex-1 overflow-auto">
          <table className="w-full text-left text-sm">
            <thead className="sticky top-0 z-10 border-b border-border bg-muted text-[11px] font-semibold uppercase tracking-wider text-muted-foreground">
              <tr>
                <th className="px-4 py-2.5">Pipeline</th>
                <th className="px-4 py-2.5">DAG Run ID</th>
                <th className="px-4 py-2.5">State</th>
                <th className="px-4 py-2.5">Dataset</th>
                <th className="px-4 py-2.5">Engine</th>
                <th className="px-4 py-2.5 text-right">Started</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-border">
              {activeRuns.map((r) => (
                <tr key={r.dag_run_id} className="cursor-pointer hover:bg-muted/30" onClick={() => onSelectRun(r)} onKeyDown={(e) => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); onSelectRun(r); } }} tabIndex={0} aria-label={`Open ${r.dag_id} run ${r.dag_run_id}`}>
                  <td className="px-4 py-3 font-medium capitalize">{r.dag_id.replace("thesis_", "")}</td>
                  <td className="px-4 py-3 font-mono text-xs text-muted-foreground">{r.dag_run_id}</td>
                  <td className="px-4 py-3"><StateBadge state={r.state} /></td>
                  <td className="px-4 py-3 font-mono text-xs">{String(r.conf["dataset"] ?? "all")}</td>
                  <td className="px-4 py-3 font-mono text-xs">{String(r.conf["executor"] ?? "local")}</td>
                  <td className="px-4 py-3 text-right text-xs text-muted-foreground">
                    {formatDate(r.start_date ?? r.logical_date)}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
          {!activeRuns.length && (
            <div className="px-4 py-12 text-center text-sm text-muted-foreground">
              No pipelines are running right now.
            </div>
          )}
        </div>
        {pipelineRunId && <PipelineProgress data={data} pipelineDagId={pipelineDagId} pipelineRunId={pipelineRunId} pipelineRunDataset={pipelineRunDataset} pipelineRunKind={pipelineRunKind} pipelineTasks={pipelineTasks} pipelineTaskError={pipelineTaskError} onTaskRefresh={onTaskRefresh} />}
      </section>
    </div>);
  }

  if (page === "Trigger ingestion") {
    const canRun =
      triggerDatasets.some((dataset) => dataset.id === selected) &&
      !busy &&
      !(
        executor === "spark" &&
        (!sparkMaster.trim() ||
          (sparkMaster.startsWith("spark://") && !sparkDriverHost.trim()) ||
          pipelineKind === "ingestion")
      );

    const stageList = getPipelineStages(pipelineRunKind, pipelineRunDataset);
    const airflowBase = data.config.airflow_api_url.replace(/\/api\/v\d+\/?$/, "");

    return (
      <div className="h-full space-y-6 overflow-auto">
        <section className="rounded-lg border border-border bg-card p-5">
          <h2 className="text-sm font-semibold text-foreground">Run a pipeline</h2>
          <p className="mt-0.5 text-xs text-muted-foreground">
            Select the medallion stage, dataset, and execution engine.
          </p>

          <div className="mt-4 grid gap-4 sm:grid-cols-2 lg:grid-cols-4">
            <label className="space-y-1.5 text-xs font-medium text-muted-foreground">
              <span>Medallion stage</span>
              <select
                value={pipelineKind}
                onChange={(e) => {
                  const next = e.target.value as "ingestion" | "silver" | "gold";
                  setPipelineKind(next);
                  if (next === "ingestion") setExecutor("local");
                  else if (pipelineKind === "ingestion") setExecutor(data.config.executor ?? "local");
                  if (next === "silver") setSelected(silverRegistry[0]?.dataset_id ?? "");
                }}
                className="w-full rounded-md border border-input bg-background px-3 py-2 text-sm text-foreground outline-none focus:ring-2 focus:ring-ring"
              >
                <option value="ingestion">Bronze ingestion</option>
                <option value="silver">Silver processing</option>
                <option value="gold">Gold processing</option>
              </select>
            </label>

            {pipelineKind === "ingestion" && <label className="space-y-1.5 text-xs font-medium text-muted-foreground">
                <span>Ingestion DAG</span>
                <select value={ingestionDagId} onChange={(e) => setIngestionDagId(e.target.value)} className="w-full rounded-md border border-input bg-background px-3 py-2 text-sm text-foreground outline-none focus:ring-2 focus:ring-ring">
                  {(ingestionDags.length ? ingestionDags : [{ dag_id: "thesis_ingestion", description: "Built-in ingestion DAG" }]).map((dag) => <option key={dag.dag_id} value={dag.dag_id}>{dag.dag_id}</option>)}
                </select>
            </label>}

            <label className="space-y-1.5 text-xs font-medium text-muted-foreground">
              <span>Dataset</span>
              <select
                value={selected}
                onChange={(e) => setSelected(e.target.value)}
                className="w-full rounded-md border border-input bg-background px-3 py-2 text-sm text-foreground outline-none focus:ring-2 focus:ring-ring"
              >
                <option value="" disabled>Select a dataset</option>
                {triggerDatasets.map((d) => (
                  <option key={d.id} value={d.id}>
                    {d.name} ({d.modality.toUpperCase()})
                  </option>
                ))}
              </select>
            </label>

            {pipelineKind !== "ingestion" && (
              <label className="space-y-1.5 text-xs font-medium text-muted-foreground">
                <span>Execution engine</span>
                <select
                  value={executor}
                  onChange={(e) => setExecutor(e.target.value as "local" | "spark")}
                  className="w-full rounded-md border border-input bg-background px-3 py-2 text-sm text-foreground outline-none focus:ring-2 focus:ring-ring"
                >
                  <option value="local">Local CPU · Airflow host</option>
                  <option value="spark">Apache Spark cluster</option>
                </select>
              </label>
            )}

            <div className="flex items-end">
              <button
                type="button"
                disabled={!canRun}
                onClick={() =>
                  onTrigger(selected, pipelineKind, executor, sparkMaster.trim(), sparkDriverHost.trim(), ingestionDagId)
                }
                className="inline-flex w-full items-center justify-center gap-2 rounded-md bg-primary px-4 py-2 text-sm font-medium text-primary-foreground transition-opacity hover:opacity-90 disabled:opacity-50"
              >
                {busy ? <Loader2 className="size-4 animate-spin" /> : <Play className="size-4" />}
                {busy ? "Starting…" : `Run ${pipelineKind}`}
              </button>
            </div>
          </div>

          {pipelineKind === "silver" && silverRegistry.length === 0 && (
            <div role="status" className="mt-4 rounded-md border border-border bg-muted/40 px-3 py-2 text-xs text-muted-foreground">
              {silverError || "The API returned no Silver-enabled datasets."}
            </div>
          )}

          {pipelineKind !== "ingestion" && executor === "spark" && (
            <div className="mt-4 grid gap-4 border-t border-border pt-4 sm:grid-cols-2">
              <label className="space-y-1.5 text-xs font-medium text-muted-foreground">
                <span>Spark master URL</span>
                <input
                  value={sparkMaster}
                  onChange={(e) => setSparkMaster(e.target.value)}
                  placeholder="spark://spark-master:7077"
                  className="w-full rounded-md border border-input bg-background px-3 py-2 font-mono text-xs text-foreground outline-none focus:ring-2 focus:ring-ring"
                />
              </label>
              {sparkMaster.startsWith("spark://") && (
                <label className="space-y-1.5 text-xs font-medium text-muted-foreground">
                  <span>Driver host reachable by workers</span>
                  <input
                    value={sparkDriverHost}
                    onChange={(e) => setSparkDriverHost(e.target.value)}
                    placeholder="host.docker.internal or worker-reachable IP"
                    className="w-full rounded-md border border-input bg-background px-3 py-2 font-mono text-xs text-foreground outline-none focus:ring-2 focus:ring-ring"
                  />
                </label>
              )}
            </div>
          )}

          {notice && (
            <div className="mt-4 rounded-md border border-primary/25 bg-primary/10 px-3 py-2 text-xs font-medium text-primary">
              {notice}
            </div>
          )}
        </section>

        {pipelineRunId && <PipelineProgress data={data} pipelineDagId={pipelineDagId} pipelineRunId={pipelineRunId} pipelineRunDataset={pipelineRunDataset} pipelineRunKind={pipelineRunKind} pipelineTasks={pipelineTasks} pipelineTaskError={pipelineTaskError} onTaskRefresh={onTaskRefresh} />}
      </div>
    );
  }

  if (page === "Airflow runs") {
    return (
      <section className="flex h-full flex-col overflow-auto rounded-lg border border-border bg-card">
        <div className="flex items-center justify-between border-b border-border px-4 py-3">
          <h2 className="text-sm font-semibold text-foreground">
            Airflow DAG runs <span className="ml-1 font-mono text-muted-foreground">({filteredAirflow.length})</span>
          </h2>
          <span className="text-xs text-muted-foreground">Ingestion, Silver & Gold DAGs</span>
        </div>
        {airflowError && (
          <div role="alert" className="border-b border-status-failed/20 bg-status-failed/5 px-4 py-3 text-xs text-status-failed">
            Airflow API not connected · {airflowError}
          </div>
        )}
        <div className="min-h-0 flex-1 overflow-auto">
          <table className="w-full text-left text-sm">
            <thead className="sticky top-0 z-10 border-b border-border bg-muted text-[11px] font-semibold uppercase tracking-wider text-muted-foreground">
              <tr>
                <th className="px-4 py-2.5">DAG</th>
                <th className="px-4 py-2.5">Run ID</th>
                <th className="px-4 py-2.5">State</th>
                <th className="px-4 py-2.5">Dataset</th>
                <th className="px-4 py-2.5">Engine</th>
                <th className="px-4 py-2.5 text-right">Started</th>
                <th className="px-4 py-2.5 text-right">Finished</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-border">
              {filteredAirflow.map((r) => (
                <tr key={r.dag_run_id} className="hover:bg-muted/30">
                  <td className="px-4 py-3 font-medium capitalize">{r.dag_id.replace("thesis_", "")}</td>
                  <td className="px-4 py-3 font-mono text-xs text-muted-foreground">{r.dag_run_id}</td>
                  <td className="px-4 py-3"><StateBadge state={r.state} /></td>
                  <td className="px-4 py-3 font-mono text-xs">{String(r.conf["dataset"] ?? "all")}</td>
                  <td className="px-4 py-3 font-mono text-xs">{String(r.conf["executor"] ?? "local")}</td>
                  <td className="px-4 py-3 text-right text-xs text-muted-foreground">{formatDate(r.start_date)}</td>
                  <td className="px-4 py-3 text-right text-xs text-muted-foreground">{formatDate(r.end_date)}</td>
                </tr>
              ))}
            </tbody>
          </table>
          {!filteredAirflow.length && !airflowError && (
            <div className="px-4 py-12 text-center text-sm text-muted-foreground">No DAG runs were returned by the Airflow API.</div>
          )}
        </div>
      </section>
    );
  }

  if (page === "Failures & retries") {
    return (
      <section className="flex h-full flex-col overflow-auto rounded-lg border border-border bg-card">
        <div className="flex items-center justify-between border-b border-border px-4 py-3">
          <h2 className="text-sm font-semibold text-foreground">
            Ingestion failures <span className="ml-1 font-mono text-muted-foreground">({filteredFailures.length})</span>
          </h2>
          <span className="text-xs text-muted-foreground">Retained for investigation & reruns</span>
        </div>
        {notice && (
          <div className="border-b border-border bg-primary/10 px-4 py-2 text-xs font-medium text-primary">
            {notice}
          </div>
        )}
        <div className="min-h-0 flex-1 overflow-auto">
          <table className="w-full text-left text-sm">
            <thead className="sticky top-0 z-10 border-b border-border bg-muted text-[11px] font-semibold uppercase tracking-wider text-muted-foreground">
              <tr>
                <th className="px-4 py-2.5">Dataset</th>
                <th className="px-4 py-2.5">Failed at</th>
                <th className="px-4 py-2.5">Error</th>
                <th className="px-4 py-2.5 text-right">Action</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-border">
              {filteredFailures.map((f, idx) => (
                <tr key={`${f.dataset}-${idx}`} className="hover:bg-muted/30">
                  <td className="px-4 py-3 font-mono text-xs font-semibold text-foreground">{f.dataset}</td>
                  <td className="px-4 py-3 text-xs text-muted-foreground">{formatDate(f.failed_at)}</td>
                  <td className="px-4 py-3">
                    <div className="text-xs font-medium text-status-failed">{f.error}</div>
                    {f.url && (
                      <div className="mt-0.5 max-w-md truncate font-mono text-[11px] text-muted-foreground">
                        {f.url}
                      </div>
                    )}
                  </td>
                  <td className="px-4 py-3 text-right">
                    <button
                      type="button"
                      onClick={() => onTrigger(f.dataset, "ingestion", "local", "", "", ingestionDagId)}
                      className="inline-flex items-center gap-1.5 rounded-md border border-border bg-background px-2.5 py-1 text-xs font-medium hover:bg-muted"
                    >
                      <RefreshCw className="size-3" />
                      Rerun
                    </button>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
          {!filteredFailures.length && (
            <div className="px-4 py-12 text-center text-sm text-muted-foreground">
              No ingestion failures recorded.
            </div>
          )}
        </div>
      </section>
    );
  }

  return (
    <section className="flex h-full flex-col overflow-auto rounded-lg border border-border bg-card">
      <div className="flex items-center justify-between border-b border-border px-4 py-3">
        <h2 className="text-sm font-semibold text-foreground">
          Catalog run history <span className="ml-1 font-mono text-muted-foreground">({filteredRuns.length})</span>
        </h2>
        <span className="text-xs text-muted-foreground">Most recent 100 catalog runs</span>
      </div>
      <div className="min-h-0 flex-1 overflow-auto">
        <table className="w-full text-left text-sm">
          <thead className="sticky top-0 z-10 border-b border-border bg-muted text-[11px] font-semibold uppercase tracking-wider text-muted-foreground">
            <tr>
              <th className="px-4 py-2.5">Dataset</th>
              <th className="px-4 py-2.5">Run ID</th>
              <th className="px-4 py-2.5">Status</th>
              <th className="px-4 py-2.5 text-right">Ingested</th>
              <th className="px-4 py-2.5 text-right">Failed</th>
              <th className="px-4 py-2.5">Notes</th>
              <th className="px-4 py-2.5 text-right">Started</th>
            </tr>
          </thead>
          <tbody className="divide-y divide-border">
            {filteredRuns.map((r) => (
              <tr key={r.id} className="hover:bg-muted/30">
                <td className="px-4 py-3 font-medium">
                  {data.datasets.find((d) => d.id === r.dataset)?.name ?? r.dataset}
                </td>
                <td className="px-4 py-3 font-mono text-xs text-muted-foreground">{r.id}</td>
                <td className="px-4 py-3"><StateBadge state={r.status} /></td>
                <td className="tabular-nums px-4 py-3 text-right font-mono text-xs">{fmt(r.ingested)}</td>
                <td className="tabular-nums px-4 py-3 text-right font-mono text-xs text-status-failed">
                  {r.failed || "—"}
                </td>
                <td className="max-w-xs truncate px-4 py-3 text-xs text-muted-foreground">{r.notes ?? "—"}</td>
                <td className="px-4 py-3 text-right text-xs text-muted-foreground">{formatDate(r.started)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </section>
  );
}
