import { lazy, Suspense, useEffect, useRef, useState } from "react";
import { FileCode2, Play, Save, Send, ShieldCheck } from "lucide-react";
import { apiUrl } from "@/lib/pipeline-types";
import { ProjectEditor } from "./ProjectEditor";

const Editor = lazy(() => import("./WorkbookMonaco"));

type WorkbookDag = { dag_id: string; file_name?: string; status?: "draft" | "published"; updated_at?: string };
type Validation = { valid: boolean; errors?: (string | { message?: string; line?: number })[] };

function starter(dagId: string, projectId: string) {
  return `from airflow.sdk import DAG
from pendulum import datetime

from thesis_ingest.projects.airflow import add_project_tasks
from thesis_ingest.projects.registry import releases

PIPELINE_NAME = "${projectId}"

# Only expose this manual entry point when the project has an active release.
project = next((r for r in releases() if r["id"] == PIPELINE_NAME and r.get("active")), None)
if project:
    with DAG(
        dag_id="${dagId}",
        description="Run the active ${projectId} Workbook project",
        start_date=datetime(2026, 1, 1),
        schedule=None,
        catchup=False,
        is_paused_upon_creation=False,
        max_active_runs=1,
        tags=["pipeline_type=ingestion"],
    ) as dag:
        add_project_tasks(dag, project)
`;
}

export function WorkbookView() {
  const [legacy, setLegacy] = useState(false);
  const [opened, setOpened] = useState(false);
  return (
    <section className="flex h-[calc(100dvh-3.5rem)] min-h-[560px] flex-col bg-background">
      <nav aria-label="Workbook" className="flex gap-4 border-b border-border px-4 text-sm">
        {["Projects", "Airflow DAGs"].map((label, index) => (
          <button key={label} aria-pressed={legacy === Boolean(index)}
            className="border-b-2 border-transparent py-2 aria-pressed:border-primary aria-pressed:text-primary"
            onClick={() => { setLegacy(Boolean(index)); if (index) setOpened(true); }}>{label}</button>
        ))}
      </nav>
      <div hidden={legacy} className="min-h-0 flex-1"><ProjectEditor /></div>
      {opened && <div hidden={!legacy} className="min-h-0 flex-1"><DagEditor /></div>}
    </section>
  );
}

function DagEditor() {
  const dialog = useRef<HTMLDialogElement>(null);
  const [projects, setProjects] = useState<{id: string; digest?: string}[]>([]);
  const [treeOpen, setTreeOpen] = useState(true);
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

    if (next) {
      const detail = await request(`/api/workbook/dags/${encodeURIComponent(next)}`);
      setSelected(next);
      setSource(detail.source || "");
      setSavedSource(detail.source || "");
      setStatus(detail.status || items.find((dag) => dag.dag_id === next)?.status || "draft");
    } else {
      setSelected("");
      setSource("");
      setSavedSource("");
      setStatus("");
    }
  };

  useEffect(() => {
    setBusy(true);
    void loadList().finally(() => setBusy(false)).catch((reason) => setError(reason instanceof Error ? reason.message : "Workbook API unavailable"));
  }, []);

  const run = async (action: "save" | "validate" | "publish" | "create", form?: FormData) => {
    setBusy(true);
    setError("");
    setValidation(null);
    try {
      let dagId = selected;
      if (action === "create") {
        dagId = String(form?.get("filename") ?? "").trim().replace(/\.py$/, "");
        const projectId = String(form?.get("project") ?? "").trim();
        if (!/^[A-Za-z][A-Za-z0-9_-]*$/.test(dagId)) throw Error("Enter a Python filename starting with a letter. Use letters, numbers, underscores or hyphens.");
        if (!/^[a-z][a-z0-9_]{0,47}$/.test(projectId)) throw Error("Enter a valid project ID using lowercase letters, numbers or underscores.");
        await request("/api/workbook/dags", {
          method: "POST", headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ dag_id: dagId, source: starter(dagId, projectId) }),
        });
        dialog.current?.close();
        await loadList(dagId);
        setStatus("draft");
        setError("");
      } else {
        if (!dagId) throw new Error("Select or create a DAG first.");
        const base = `/api/workbook/dags/${encodeURIComponent(dagId)}`;
        if (action === "save") {
          await request(base, { method: "PUT", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ source }) });
          setDags(items => items.map(d => d.dag_id === dagId ? { ...d, status: "draft" } : d));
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
    if (busy || dagId === selected) return;
    if (dirty && !window.confirm("Discard unsaved changes and open another DAG?")) return;
    setBusy(true);
    setError("");
    setValidation(null);
    try {
      const detail = await request(`/api/workbook/dags/${encodeURIComponent(dagId)}`);
      setSelected(dagId);
      setSource(detail.source || "");
      setSavedSource(detail.source || "");
      setStatus(detail.status || dags.find(d => d.dag_id === dagId)?.status || "draft");
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : "Could not load DAG source");
    } finally {
      setBusy(false);
    }
  };

  const dirty = source !== savedSource;
  function createDag() {
    if (dirty && !window.confirm("Discard unsaved changes and create another DAG?")) return;
    setTreeOpen(true);
    setError("");
    dialog.current?.querySelector("form")?.reset();
    dialog.current?.showModal();
    void request("/api/projects").then(body => setProjects(body.projects ?? [])).catch(() => setProjects([]));
  }
  async function refreshTree() {
    setBusy(true);
    setError("");
    try {
      const body = await request("/api/workbook/dags");
      setDags(body.dags || []);
    } catch (reason) {
      setError(String(reason));
    } finally {
      setBusy(false);
    }
  }
  return (
    <section className="flex h-full flex-col bg-background">
      <dialog ref={dialog} aria-labelledby="create-dag-title" onClose={() => setError("")}
        className="m-auto w-[min(26rem,92vw)] rounded-xl border border-border bg-card p-5 text-foreground shadow-xl backdrop:bg-black/50">
        <form className="space-y-4 text-sm" onSubmit={event => {
          event.preventDefault();
          void run("create", new FormData(event.currentTarget));
        }}>
          <h2 className="text-lg font-semibold" id="create-dag-title">New Airflow DAG</h2>
          <label className="block">Filename
            <input autoFocus required name="filename" placeholder="mimic_dag.py" className="mt-1 block w-full rounded-md border border-border bg-background p-2"/>
            <span className="text-xs text-muted-foreground">The filename without .py becomes the DAG ID.</span>
          </label>
          <label className="block">Workbook project
            <input required name="project" list="dag-projects" placeholder="Choose or enter a project ID" className="mt-1 block w-full rounded-md border border-border bg-background p-2"/>
            <datalist id="dag-projects">{projects.map(p => <option key={p.id} value={p.id}>{p.digest ? "Published" : "Draft"}</option>)}</datalist>
            <span className="text-xs text-muted-foreground">Publish the project before validating the DAG. Airflow uses its active release.</span>
          </label>
          {error && <p role="alert" className="text-destructive">{error}</p>}
          <div className="flex justify-end gap-3">
            <button type="button" disabled={busy} onClick={() => dialog.current?.close()}>Cancel</button>
            <button disabled={busy} className="rounded-md bg-primary px-3 py-2 text-primary-foreground">Create DAG</button>
          </div>
        </form>
      </dialog>
      <div className="grid min-h-0 flex-1 grid-rows-[auto_minmax(0,1fr)] overflow-hidden lg:grid-cols-[245px_minmax(0,1fr)] lg:grid-rows-1">
        <aside aria-label="Airflow DAG explorer" className="project-explorer max-h-52 lg:max-h-none">
          <header>
            Explorer
            <button title="More Actions" aria-label="More Actions" popoverTarget="dag-actions" className="tool">{"\uea7c"}</button>
            <div popover="auto" id="dag-actions" onClick={e => e.currentTarget.hidePopover()}>
              <button disabled={busy} onClick={createDag}>New DAG…</button>
              <button disabled={busy} onClick={refreshTree}>Refresh Explorer</button>
            </div>
          </header>
          <div className="explorer-heading">
            <button className="flex flex-1 items-center" aria-expanded={treeOpen} onClick={() => setTreeOpen(!treeOpen)}>
              <span className="twist" aria-hidden>{treeOpen ? "\ueab4" : "\ueab6"}</span>Airflow DAGs
            </button>
            <button className="tool" title="New DAG…" aria-label="New DAG" disabled={busy} onClick={createDag}>{"\uea7f"}</button>
            <button className="tool" title="Refresh Explorer" aria-label="Refresh Explorer" disabled={busy} onClick={refreshTree}>{"\ueb37"}</button>
          </div>
          {treeOpen && <div className="explorer-tree" onKeyDown={event => {
            if (!(event.target instanceof HTMLButtonElement)) return;
            if (event.key !== "ArrowDown" && event.key !== "ArrowUp") return;
            event.preventDefault();
            const row = event.key === "ArrowDown" ? event.target.nextElementSibling : event.target.previousElementSibling;
            if (row instanceof HTMLButtonElement) row.focus();
          }}>
            {dags.map(dag => {
              const current = selected === dag.dag_id;
              const name = dag.file_name || dag.dag_id + ".py";
              const state = current ? (dirty ? "unsaved" : status) : dag.status;
              return <button key={dag.dag_id} className="explorer-row" aria-current={current || undefined}
                title={name} disabled={busy} onClick={() => void selectDag(dag.dag_id)}>
                <span className="seti" aria-hidden>{"\ue07b"}</span>
                <span className="min-w-0 flex-1 truncate">{name}</span>
                <span className="ml-1 text-[10px] opacity-80">{state}</span>
              </button>;
            })}
            {!dags.length && !busy && !error && <button className="explorer-row" onClick={createDag}>+ New DAG</button>}
          </div>}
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
            <Suspense fallback="Loading editor…">
              <Editor key={selected} height="100%" language="python" value={source} onChange={(value) => setSource(value || "")} options={{ minimap: { enabled: false }, fontSize: 13, scrollBeyondLastLine: false, automaticLayout: true, readOnly: busy || !selected }} />
            </Suspense>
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
