export type Dataset = {
  id: string;
  name: string;
  modality: string;
  access_tier: string;
  version: string | null;
  records: number;
  files: number;
  bytes: number;
  status: string | null;
  expected: number | null;
  ingested: number;
  failed: number;
  last_run: string | null;
};

export type SilverDataset = {
  dataset_id: string;
  display_name: string;
  modality: string;
  adapter: string;
};

export type ProcessingRun = {
  dataset: string;
  layer: string;
  status: string;
  expected: number;
  processed: number;
  failed: number;
  started: string;
  version: string;
};

export type CatalogRun = {
  id: string;
  dataset: string;
  status: string;
  expected: number | null;
  ingested: number;
  failed: number;
  started: string;
  finished: string | null;
  notes: string | null;
};

export type QualityMetric = {
  dataset: string;
  layer: string;
  metric: string;
  observations: number;
  passed: number;
  failed: number;
  average: number | null;
};

export type PipelineFailure = {
  dataset: string;
  url: string | null;
  error: string;
  failed_at: string;
};

export type LineageRow = {
  dataset: string;
  bronze: number;
  silver: number;
  gold: number;
  ml_ready: number;
};

export type PipelineConfig = {
  executor?: "local" | "spark";
  spark_master?: string;
  spark_driver_host?: string;
  catalog_configured: boolean;
  bronze_root: string;
  airflow_api_url: string;
  airflow_auth_configured: boolean;
};

export type Overview = {
  datasets: Dataset[];
  processing: ProcessingRun[];
  runs: CatalogRun[];
  quality: QualityMetric[];
  failures: PipelineFailure[];
  lineage: LineageRow[];
  config: PipelineConfig;
};

export type AirflowRun = {
  dag_id: string;
  dag_run_id: string;
  state: string;
  logical_date: string | null;
  start_date: string | null;
  end_date: string | null;
  conf: Record<string, unknown>;
};

export type AirflowTask = {
  task_id: string;
  state: string | null;
  start_date: string | null;
  end_date: string | null;
  try_number: number | null;
};

export type AirflowDag = {
  dag_id: string;
  description?: string | null;
  is_paused?: boolean;
  tags?: string[];
};

export type DatasetRecord = {
  id: string;
  subject: string | null;
  format: string;
  sampling_rate: number | null;
  duration: number | null;
  width: number | null;
  height: number | null;
  attributes: Record<string, unknown>;
  file_count: number;
  ohif_study_uid?: string;
};

export type DatasetFile = {
  role: string;
  uri: string;
  bytes: number;
  sha256: string;
  source_url: string | null;
  checksum_verified: boolean | null;
};

export type SignalData = {
  format: string;
  sampling_rate: number | null;
  channels: string[];
  samples: Record<string, number | null>[];
  track_id?: string;
  track_name?: string;
  case_id?: string;
  case_info?: Record<string, string>;
  signal_role?: string | null;
};

export type LayerRecord = {
  split?: string | null;
  metadata?: { qc_status?: string; qc_flags?: string[] };
  id: string;
  subject: string | null;
  version: string;
  bronze_uri: string | null;
  silver_uri: string | null;
  gold_uri: string | null;
  gold_image_uri: string | null;
};

export type PageId =
  | "Overview"
  | "Workbook"
  | "Running pipelines"
  | "Trigger ingestion"
  | "Airflow runs"
  | "Catalog run history"
  | "Failures & retries"
  | "Bronze Layer"
  | "Silver catalog"
  | "Silver processing runs"
  | "Silver quality checks"
  | "Gold catalog"
  | "Gold processing runs"
  | "Gold quality checks"
  | "Gold lineage"
  | "Playground"
  | "Agents"
  | "Experiments"
  | "Models"
  | "Settings";

export function apiUrl(path: string): string {
  const envBase = import.meta.env["VITE_API_BASE_URL"];
  if (typeof envBase === "string" && envBase.trim()) {
    return `${envBase.replace(/\/$/, "")}${path}`;
  }
  if (
    typeof window !== "undefined" &&
    (window.location.protocol === "tauri:" || window.location.hostname === "tauri.localhost")
  ) {
    return `http://127.0.0.1:8000${path}`;
  }
  return path;
}

export function fmt(n: number): string {
  return new Intl.NumberFormat().format(n);
}

export function formatBytes(n: number | string): string {
  const units = ["B", "KB", "MB", "GB", "TB"];
  let i = 0;
  let v = Number(n) || 0;
  while (v >= 1024 && i < units.length - 1) {
    v /= 1024;
    i++;
  }
  return `${v.toFixed(i ? 1 : 0)} ${units[i]}`;
}

export function formatDate(s: string | null): string {
  if (!s) return "—";
  const d = new Date(s);
  if (Number.isNaN(d.getTime())) return s;
  return d.toLocaleString(undefined, { dateStyle: "medium", timeStyle: "short" });
}
