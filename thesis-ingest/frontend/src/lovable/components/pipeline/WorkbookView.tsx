import { useEffect, useState } from "react";
import Editor from "@monaco-editor/react";
import { FileCode2, FilePlus2, Play, Save, Send, ShieldCheck } from "lucide-react";
import { apiUrl } from "@/lib/pipeline-types";

type WorkbookDag = { dag_id: string; file_name?: string; status?: "draft" | "published"; updated_at?: string };
type Validation = { valid: boolean; errors?: (string | { message?: string; line?: number })[] };

const STARTER = `from airflow import DAG\nfrom airflow.operators.empty import EmptyOperator\nfrom pendulum import datetime\n\nwith DAG(\n    dag_id="my_ingestion_pipeline",\n    start_date=datetime(2026, 1, 1),\n    schedule=None,\n    catchup=False,\n    tags=["pipeline_type=ingestion"],\n) as dag:\n    start = EmptyOperator(task_id="start")\n    finish = EmptyOperator(task_id="finish")\n    start >> finish\n`;

export function WorkbookView() {
  const [dags, setDags] = useState<WorkbookDag[]>([]);
  const [selected, setSelected] = useState("");
  const [source, setSource] = useState("");
  const [savedSource, setSavedSource] = useState("");
  const [status, setStatus] = useState("");
  const [error, setError] = useState("");
  const [validation, setValidation] = useState<Validation | null>(null);
  const [busy, setBusy] = useState(false);

  const request = async (path: string, init?: RequestInit) => {
    const response = await fetch(apiUrl(path), init);
    const body = await response.json().catch(() => ({}));
    if (!response.ok) throw new Error(body.error || `Request failed (HTTP ${response.status})`);
    return body;
  };

  const loadList = async (keep = selected) => {
    const body = await request("/api/workbook/dags");
    const items: WorkbookDag[] = body.dags || [];
    setDags(items);
    const next = items.some((dag) => dag.dag_id === keep) ? keep : items[0]?.dag_id || "";
    setSelected(next);
    if (next) {
      const detail = await request(`/api/workbook/dags/${encodeURIComponent(next)}`);
      setSource(detail.source || "");
      setSavedSource(detail.source || "");
      setStatus(detail.status || items.find((dag) => dag.dag_id === next)?.status || "draft");
    } else {
      setSource("");
      setSavedSource("");
      setStatus("");
    }
  };

  useEffect(() => {
    void loadList().catch((reason) => setError(reason instanceof Error ? reason.message : "Workbook API unavailable"));
  }, []);

  const run = async (action: "save" | "validate" | "publish" | "create") => {
    setBusy(true);
    setError("");
    setValidation(null);
    try {
      let dagId = selected;
      if (action === "create") {
        dagId = window.prompt("New DAG id (letters, numbers, and underscores)")?.trim() || "";
        if (!/^[a-zA-Z][a-zA-Z0-9_]{2,100}$/.test(dagId)) throw new Error("Enter a valid DAG id (3–101 letters, numbers, or underscores). ");
        await request("/api/workbook/dags", {
          method: "POST", headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ dag_id: dagId, source: STARTER }),
        });
        await loadList(dagId);
        setStatus("draft");
        setError("");
      } else {
        if (!dagId) throw new Error("Select or create a DAG first.");
        const base = `/api/workbook/dags/${encodeURIComponent(dagId)}`;
        if (action === "save") {
          await request(base, { method: "PUT", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ source }) });
          setSavedSource(source);
          setStatus("draft");
        } else {
          if (source !== savedSource) throw new Error("Save the draft before validating or publishing it.");
          const result = await request(`${base}/${action}`, { method: "POST" }) as Validation;
          setValidation(result);
          if (!result.valid) return;
          if (action === "publish") {
            setStatus("published");
            await loadList(dagId);
          }
        }
      }
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : "Workbook request failed");
    } finally {
      setBusy(false);
    }
  };

  const selectDag = async (dagId: string) => {
    setSelected(dagId);
    setError("");
    setValidation(null);
    try {
      const detail = await request(`/api/workbook/dags/${encodeURIComponent(dagId)}`);
      setSource(detail.source || "");
      setSavedSource(detail.source || "");
      setStatus(detail.status || "draft");
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : "Could not load DAG source");
    }
  };

  const dirty = source !== savedSource;
  return (
    <section className="flex h-[calc(100dvh-3.5rem)] min-h-[520px] flex-col bg-background">
      <header className="flex shrink-0 flex-wrap items-center justify-between gap-3 border-b border-border px-4 py-3 sm:px-6">
        <div><h1 className="text-lg font-semibold">DAG Workbook</h1><p className="text-xs text-muted-foreground">Edit, validate, and publish Airflow DAGs.</p></div>
        <button type="button" onClick={() => void run("create")} disabled={busy} className="inline-flex items-center gap-2 rounded-md border border-border bg-card px-3 py-2 text-sm hover:bg-muted"><FilePlus2 className="size-4"/>New DAG</button>
      </header>
      <div className="grid min-h-0 flex-1 overflow-hidden lg:grid-cols-[240px_minmax(0,1fr)]">
        <aside className="max-h-40 overflow-y-auto border-b border-border bg-muted/20 p-3 lg:max-h-none lg:border-b-0 lg:border-r">
          <div className="mb-2 text-xs font-semibold uppercase tracking-wide text-muted-foreground">DAG files</div>
          {dags.map((dag) => <button key={dag.dag_id} type="button" onClick={() => void selectDag(dag.dag_id)} className={`mb-1 flex w-full items-center gap-2 rounded-md px-2.5 py-2 text-left text-sm ${selected === dag.dag_id ? "bg-primary/10 text-primary" : "hover:bg-muted"}`}><FileCode2 className="size-4 shrink-0"/><span className="min-w-0 flex-1 truncate">{dag.file_name || `${dag.dag_id}.py`}</span><span className="text-[10px] text-muted-foreground">{dag.status || "draft"}</span></button>)}
          {!dags.length && !error && <p className="px-2 py-3 text-xs text-muted-foreground">No workbook DAGs yet.</p>}
        </aside>
        <div className="flex min-h-0 min-w-0 flex-col">
          <div className="flex flex-wrap items-center justify-between gap-2 border-b border-border px-3 py-2">
            <div className="flex items-center gap-2 text-sm font-medium"><FileCode2 className="size-4 text-primary"/>{selected ? `${selected}.py` : "No DAG selected"}<span className={`rounded-full px-2 py-0.5 text-[10px] ${status === "published" ? "bg-status-success/10 text-status-success" : "bg-status-queued/10 text-status-queued"}`}>{dirty ? "unsaved draft" : status || "draft"}</span></div>
            <div className="flex flex-wrap gap-1.5">
              <button type="button" onClick={() => void run("save")} disabled={busy || !selected || !dirty} className="inline-flex items-center gap-1.5 rounded-md border border-border px-2.5 py-1.5 text-xs disabled:opacity-50"><Save className="size-3.5"/>Save draft</button>
              <button type="button" onClick={() => void run("validate")} disabled={busy || !selected || dirty} className="inline-flex items-center gap-1.5 rounded-md border border-border px-2.5 py-1.5 text-xs disabled:opacity-50"><ShieldCheck className="size-3.5"/>Validate</button>
              <button type="button" onClick={() => void run("publish")} disabled={busy || !selected || dirty || validation?.valid !== true} className="inline-flex items-center gap-1.5 rounded-md bg-primary px-2.5 py-1.5 text-xs text-primary-foreground disabled:opacity-50"><Send className="size-3.5"/>Publish</button>
            </div>
          </div>
          <div className="min-h-0 flex-1">
            <Editor height="100%" language="python" theme="vs-dark" value={source} onChange={(value) => setSource(value || "")} options={{ minimap: { enabled: false }, fontSize: 13, scrollBeyondLastLine: false, automaticLayout: true, readOnly: !selected }} />
          </div>
          {(error || validation) && <div className="border-t border-border p-3 text-xs" role={error ? "alert" : "status"}>
            {error && <p className="text-status-failed">{error}</p>}
            {validation && <div className={validation.valid ? "text-status-success" : "text-status-failed"}><p>{validation.valid ? "Validation passed." : "Validation failed."}</p>{validation.errors?.map((item, index) => <p key={index} className="mt-1 font-mono">{typeof item === "string" ? item : `${item.line ? `Line ${item.line}: ` : ""}${item.message || "Invalid DAG"}`}</p>)}</div>}
          </div>}
          <div className="flex items-center gap-2 border-t border-border px-3 py-2 text-[11px] text-muted-foreground"><Play className="size-3.5"/>Drafts are not loaded by Airflow until published.</div>
        </div>
      </div>
    </section>
  );
}
