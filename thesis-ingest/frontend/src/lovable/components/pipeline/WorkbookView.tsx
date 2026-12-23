import { lazy, Suspense, useEffect, useState } from "react";
import { FileCode2, Play, Save, Send, ShieldCheck } from "lucide-react";
import { apiUrl } from "@/lib/pipeline-types";
import { InlineName, useExplorerMenu } from "./ExplorerActions";
import { ProjectEditor } from "./ProjectEditor";

const Editor = lazy(() => import("./WorkbookMonaco"));

type WorkbookDag = { protected?: boolean; published?: boolean; dag_id: string; file_name?: string; status?: "draft" | "published"; updated_at?: string };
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
  const menu = useExplorerMenu();
  const [creating, setCreating] = useState(false);
  const [renaming, rename] = useState("");
  const [projects, setProjects] = useState<{id: string; digest?: string}[]>([]);
  const [treeOpen, setTreeOpen] = useState(true);
  const [dags, setDags] = useState<WorkbookDag[]>([]);
  const [selected, setSelected] = useState("");
  const [openDags, setOpenDags] = useState<string[]>([]);
  const [dagSources, setDagSources] = useState<Record<string, string>>({});
  const [dagSaved, setDagSaved] = useState<Record<string, string>>({});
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
      setOpenDags([next]);
      setDagSources({[next]: detail.source || ""});
      setDagSaved({[next]: detail.source || ""});
      setStatus(detail.status || items.find((dag) => dag.dag_id === next)?.status || "draft");
    } else {
      setSelected("");
      setSource("");
      setSavedSource("");
      setStatus("");
      setOpenDags([]);
      setDagSources({});
      setDagSaved({});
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
        setCreating(false);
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
          setDagSaved(current => ({...current, [dagId]: source}));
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
    if (openDags.includes(dagId)) {
      setSelected(dagId);
      setSource(dagSources[dagId] ?? "");
      setSavedSource(dagSaved[dagId] ?? "");
      setStatus(dags.find(d => d.dag_id === dagId)?.status || "draft");
      setValidation(null);
      setError("");
      return;
    }
    setBusy(true);
    setError("");
    setValidation(null);
    try {
      const detail = await request(`/api/workbook/dags/${encodeURIComponent(dagId)}`);
      setSelected(dagId);
      setSource(detail.source || "");
      setSavedSource(detail.source || "");
      setOpenDags(current => [...current, dagId]);
      setDagSources(current => ({...current, [dagId]: detail.source || ""}));
      setDagSaved(current => ({...current, [dagId]: detail.source || ""}));
      setStatus(detail.status || dags.find(d => d.dag_id === dagId)?.status || "draft");
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : "Could not load DAG source");
    } finally {
      setBusy(false);
    }
  };

  function changeSource(value: string) {
    setSource(value);
    setDagSources(current => ({...current, [selected]: value}));
  }

  function closeDag(dagId: string) {
    const remaining = openDags.filter(item => item !== dagId);
    setOpenDags(remaining);
    setDagSources(current => {const next = {...current}; delete next[dagId]; return next;});
    setDagSaved(current => {const next = {...current}; delete next[dagId]; return next;});
    if (selected === dagId) {
      const next = remaining[Math.max(0, openDags.indexOf(dagId) - 1)];
      if (next) void selectDag(next);
      else { setSelected(""); setSource(""); setSavedSource(""); setStatus(""); }
    }
  }

  const dirty = source !== savedSource;
  function createDag() {
    if (dirty) return setError("Save your current draft before creating a DAG.");
    setError("");
    setTreeOpen(true);
    rename("");
    setCreating(true);
    void request("/api/projects").then(body => setProjects(body.projects ?? [])).catch(() => setProjects([]));
  }
  async function manage(dag: WorkbookDag, filename?: string) {
    if (dirty) return setError("Save your current draft before changing DAG files.");
    const name = filename?.replace(/\.py$/, "");
    if (name === dag.dag_id) return rename("");
    if (!filename && !window.confirm("Delete " + dag.dag_id + ".py?" + (dag.published ? " This removes it from Airflow." : ""))) return;
    setBusy(true);
    setError("");
    try {
      await request("/api/projects/explorer", {
        method: "POST", headers: {"Content-Type": "application/json"},
        body: JSON.stringify({kind:"dag", operation:filename ? "rename" : "delete", id:dag.dag_id, name}),
      });
      setValidation(null);
      rename("");
      await loadList(selected === dag.dag_id ? name ?? "" : selected);
    } catch (reason) { setError(String(reason)); }
    finally { setBusy(false); }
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
      <div className="grid min-h-0 flex-1 grid-rows-[auto_minmax(0,1fr)] overflow-hidden lg:grid-cols-[245px_minmax(0,1fr)] lg:grid-rows-1">
        <aside aria-label="Airflow DAG explorer" className="project-explorer max-h-52 lg:max-h-none">
          {menu.popup}
          <header>
            Explorer
            <button title="More Actions" aria-label="More Actions" popoverTarget="dag-actions" className="tool">{"\uea7c"}</button>
            <div popover="auto" id="dag-actions" onClick={e => e.currentTarget.hidePopover()}>
              <button disabled={busy} onClick={createDag}>New DAG…</button>
              <button disabled={busy} onClick={refreshTree}>Refresh Explorer</button>
            </div>
          </header>
          <div className="explorer-heading" onContextMenu={e => menu.open(e,{"New DAG":createDag,Refresh:refreshTree})}>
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
            {creating && <form className="space-y-1 py-1" onSubmit={event => {
              event.preventDefault();
              void run("create", new FormData(event.currentTarget));
            }} onKeyDown={e => { if (e.key === "Escape") setCreating(false); }}>
              <div className="explorer-row"><span className="seti" aria-hidden>{"\ue07b"}</span>
                <input autoFocus required aria-label="New DAG filename" name="filename" placeholder="pipeline.py"/>
              </div>
              <div className="explorer-row">
                <input required aria-label="Workbook project" list="dag-projects" name="project" placeholder="Project ID" />
                <datalist id="dag-projects">{projects.map(p => <option key={p.id} value={p.id}>{p.digest ? "Published" : "Draft"}</option>)}</datalist>
                <button className="tool" aria-label="Create DAG" disabled={busy}>✓</button>
                <button type="button" className="tool" aria-label="Cancel" onClick={() => setCreating(false)}>×</button>
              </div>
            </form>}
            {dags.map(dag => {
              const current = selected === dag.dag_id;
              const name = dag.file_name || dag.dag_id + ".py";
              const state = current ? (dirty ? "unsaved" : status) : dag.status;
              if (renaming === dag.dag_id) return <InlineName key={name} label="Rename DAG" value={name}
                cancel={() => rename("")} submit={value => void manage(dag,value)}/>;
              return <button onContextMenu={e => menu.open(e,{
                Open: () => void selectDag(dag.dag_id),
                "New DAG": createDag,
                Rename: dag.protected ? undefined : () => {setCreating(false); rename(dag.dag_id);},
                Delete: dag.protected ? undefined : () => void manage(dag),
              })} key={dag.dag_id} className="explorer-row" aria-current={current || undefined}
                title={name} disabled={busy} onClick={() => void selectDag(dag.dag_id)}>
                <span className="seti" aria-hidden>{"\ue07b"}</span>
                <span className="min-w-0 flex-1 truncate">{name}</span>
                <span className="ml-1 text-[10px] opacity-80">{state}</span>
              </button>;
            })}
            {!creating && !dags.length && !busy && !error && <button className="explorer-row" onClick={createDag}>+ New DAG</button>}
          </div>}
        </aside>
        <div className="flex min-h-0 min-w-0 flex-col">
          <div className="flex flex-wrap items-center justify-between gap-2 border-b border-border px-3 py-2">
            <div className="flex items-center gap-2 text-sm font-medium"><FileCode2 className="size-4 text-primary"/>{selected ? `${selected}.py` : "No DAG selected"}<span className={`rounded-full px-2 py-0.5 text-[10px] ${status === "published" ? "bg-status-success/10 text-status-success" : "bg-status-queued/10 text-status-queued"}`}>{dirty ? "unsaved draft" : status || "draft"}</span></div>
            <div className="ml-auto flex items-center justify-end gap-1.5">
              <button type="button" title="Save draft" aria-label="Save draft" onClick={() => void run("save")} disabled={busy || !selected || !dirty} className="inline-flex size-8 items-center justify-center rounded-md border border-border bg-card hover:bg-muted disabled:opacity-50"><Save className="size-4"/></button>
              <button type="button" title="Validate DAG" aria-label="Validate DAG" onClick={() => void run("validate")} disabled={busy || !selected || dirty} className="inline-flex size-8 items-center justify-center rounded-md border border-border bg-card hover:bg-muted disabled:opacity-50"><ShieldCheck className="size-4"/></button>
              <button type="button" title="Publish DAG" aria-label="Publish DAG" onClick={() => void run("publish")} disabled={busy || !selected || dirty || validation?.valid !== true} className="inline-flex size-8 items-center justify-center rounded-md bg-primary text-primary-foreground hover:opacity-90 disabled:opacity-50"><Send className="size-4"/></button>
            </div>
          </div>
          <div role="tablist" aria-label="Open Airflow DAGs" className="flex min-h-9 overflow-x-auto border-b border-border bg-muted/40">
            {openDags.map(dagId => <div key={dagId} className={`flex shrink-0 items-center border-r border-border ${selected === dagId ? "bg-background" : "text-muted-foreground"}`}>
              <button role="tab" aria-selected={selected === dagId} title={`${dagId}.py`} className="max-w-48 truncate px-3 py-2 text-xs" onClick={() => void selectDag(dagId)}>{dagId}.py{dagSources[dagId] !== dagSaved[dagId] && <span className="ml-1" aria-label="Unsaved">●</span>}</button>
              <button type="button" title={`Close ${dagId}`} aria-label={`Close ${dagId}`} className="mr-1 rounded px-1 text-muted-foreground hover:bg-muted" onClick={() => closeDag(dagId)}>×</button>
            </div>)}
          </div>
          <div className="min-h-0 flex-1">
            <Suspense fallback="Loading editor…">
              <Editor key={selected} path={`file:///airflow-dags/${selected}.py`} height="100%" language="python" value={source} onChange={(value) => changeSource(value || "")} options={{ minimap: { enabled: false }, fontSize: 13, scrollBeyondLastLine: false, automaticLayout: true, readOnly: busy || !selected }} />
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
