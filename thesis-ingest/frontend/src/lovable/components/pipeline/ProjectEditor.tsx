import { lazy, Suspense, useEffect, useRef, useState } from "react";
import { Cloud, FolderPlus, KeyRound, PanelRightClose, PanelRightOpen, Play, Save, ShieldCheck, X } from "lucide-react";
import "./ProjectExplorer.css";
import { apiUrl } from "@/lib/pipeline-types";
import { InlineName, useExplorerMenu } from "./ExplorerActions";
import { StateBadge } from "./StatusBadge";

const Editor = lazy(() => import("./WorkbookMonaco"));

type Files = Record<string, string>;
type Project = { id: string; version: string; digest?: string; builtin?: boolean };
type Manifest = Project & {
  steps: { id: string; runtime: string; layer: string; depends_on: string[]; compute_profile?: string }[];
};
type Attempt = {
  run_id: string; version: string; recorded_at: string; status: string;
  step_id: string; attempt: number; error: string | null;
  metrics: { duration_s?: number } | null;
};
type Detail = { files: Files; releases: Manifest[]; history: Attempt[] };
const yaml = "pipeline.yaml";
const button = "inline-flex h-8 items-center justify-center gap-2 rounded-md border border-border bg-card px-2.5 text-xs hover:bg-muted disabled:opacity-50";
const heading = "mb-2 text-xs font-semibold uppercase tracking-wide text-muted-foreground";

function sample(id: string, spark: boolean): Files {
  return {
    [yaml]: `id: "${id}"
version: "1.0"
schedule: null
config: {}
steps:
  - id: ingest
    entrypoint: "ingestion:run"
    runtime: python
    layer: bronze
    depends_on: []
    quality: []
  - id: transform
    entrypoint: "transform:run"
    runtime: ${spark ? "pyspark\n    compute_profile: spark_local" : "python"}
    layer: silver
    depends_on: [ingest]
    quality: []
`,
    "ingestion.py": `def run(ctx, *inputs):
    return ctx.write_bytes("file.csv", b"id,value\\n1,12\\n2,24\\n")
`,
    "transform.py": spark ? `def run(ctx, *inputs):
    df = ctx.spark.read.csv(inputs[0].uri, header=True, inferSchema=True)
    return ctx.write_parquet("data", df)
` : `def run(ctx, raw):
    from pyarrow import csv

    table = csv.read_csv(raw.uri)
    ctx.check("has_rows", table.num_rows > 0)
    return ctx.write_parquet("data.parquet", table)
`,
  };
}

function RunHistory({ history }: { history: Attempt[] }) {
  const runs = new Map<string, Attempt[]>();
  for (const item of history) {
    const attempts = runs.get(item.run_id);
    if (attempts) attempts.push(item);
    else runs.set(item.run_id, [item]);
  }
  if (!runs.size) return <p className="mt-2">No runs yet.</p>;
  return Array.from(runs, ([run, attempts]) => (
    <article key={run} className="mt-3 space-y-2 border-t border-border pt-3">
      <header title={run} className="text-muted-foreground">
        <p className="truncate font-mono text-foreground">{run}</p>
        v{attempts[0].version} · {new Date(attempts[0].recorded_at).toLocaleString()}
      </header>
      {attempts.map(item => (
        <div key={item.step_id + ":" + item.attempt}>
          <div className="flex items-center justify-between gap-2">
            <strong className="break-all">{item.step_id}</strong>
            <StateBadge state={item.status} />
          </div>
          <p className="text-muted-foreground">
            Attempt {item.attempt}
            {item.metrics?.duration_s != null && ` · ${item.metrics.duration_s.toFixed(2)} s`}
          </p>
          {item.error && <p className="line-clamp-2 break-words text-status-failed">{item.error}</p>}
        </div>
      ))}
    </article>
  ));
}

export function ProjectEditor() {
  const [sidebarOpen, setSidebarOpen] = useState(true);
  const [token, setToken] = useState("");
  const tokenDialog = useRef<HTMLDialogElement>(null);
  const [projects, setProjects] = useState<Project[]>([]);
  const [id, setId] = useState("");
  const [expanded, setExpanded] = useState(true);
  const [treeOpen, setTreeOpen] = useState(true);
  const menu = useExplorerMenu();
  const [renaming, rename] = useState("");
  const [naming, setNaming] = useState<"python" | "spark" | "file">();
  const [detail, setDetail] = useState<Detail>();
  const [files, setFiles] = useState<Files>({});
  const [file, setFile] = useState(yaml);
  const [openFiles, setOpenFiles] = useState<string[]>([]);
  const [datasetSetup, setDatasetSetup] = useState(false);
  const [preview, setPreview] = useState<Manifest>();
  const [busy, setBusy] = useState("");
  const [error, setError] = useState("");
  const [message, setMessage] = useState("");
  const dirty = !!id && files !== detail?.files;
  const current = projects.find(p => p.id === id);
  const releases = [...(detail?.releases ?? [])].sort((a,b) =>
    Number(b.digest === current?.digest) - Number(a.digest === current?.digest));
  const explorer: Project[] = id && !current ? [{ id, version: "Draft" }, ...projects] : projects;
  const builtin = current?.builtin || releases.some(r => r.builtin);
  const discard = () => !dirty || window.confirm("Discard unsaved project changes?");

  async function request(path: string, payload?: object, bearer = token, signal?: AbortSignal) {
    const headers = new Headers();
    if (bearer) headers.set("Authorization", "Bearer " + bearer);
    if (payload) headers.set("Content-Type", "application/json");
    const response = await fetch(apiUrl("/api/projects" + path), {
      headers, signal, method: payload ? "POST" : "GET", body: JSON.stringify(payload),
    });
    const data = await response.json().catch(() => null);
    if (!response.ok || !data) throw new Error(data?.error || `Project API returned HTTP ${response.status}`);
    return data;
  }

  async function perform(label: string, work: () => Promise<void>, signal?: AbortSignal) {
    setBusy(label);
    setError("");
    setMessage("");
    try {
      await work();
    } catch (reason) {
      if (!signal?.aborted) setError(reason instanceof Error ? reason.message : String(reason));
    } finally {
      if (!signal?.aborted) setBusy("");
    }
  }

  function connect(bearer: string, signal?: AbortSignal) {
    setToken(bearer);
    setProjects([]);
    select("", {});
    void perform("Connecting", async () => {
      const data = await request("", undefined, bearer, signal);
      if (!signal?.aborted) setProjects(data.projects);
    }, signal);
  }

  useEffect(() => {
    const controller = new AbortController();
    connect("", controller.signal);
    return () => controller.abort();
  }, []);

  useEffect(() => {
    if (!dirty) return;
    const warn = (event: BeforeUnloadEvent) => event.preventDefault();
    window.addEventListener("beforeunload", warn);
    return () => window.removeEventListener("beforeunload", warn);
  }, [dirty]);

  function select(next: string, sources: Files, data?: Detail) {
    setId(next);
    setTreeOpen(true);
    setExpanded(true);
    setDetail(data);
    setFile(yaml);
    setOpenFiles(Object.keys(sources).length ? [yaml] : []);
    setFiles(sources);
    setPreview(undefined);
    setError("");
    setMessage("");
  }

  function open(next: string) {
    if (!discard()) return;
    void perform("Opening", async () => {
      const data: Detail = await request("/" + encodeURIComponent(next));
      select(next, data.files, data);
    });
  }

  function edit(next: Files) {
    setFiles(next);
    setPreview(undefined);
    setMessage("");
    setError("");
  }

  function openFile(name: string) {
    setFile(name);
    setOpenFiles(current => current.includes(name) ? current : [...current, name]);
  }

  function closeFile(name: string) {
    const remaining = openFiles.filter(item => item !== name);
    setOpenFiles(remaining);
    if (file === name) setFile(remaining[Math.max(0, openFiles.indexOf(name) - 1)] ?? "");
  }

  function newProject(kind: "python" | "spark") {
    if (dirty) return setError("Save your current project before creating another.");
    setError("");
    setTreeOpen(true);
    setNaming(kind);
  }

  function create(name: string) {
    if (!name) return;
    if (!/^[a-z][a-z0-9_]{0,47}$/.test(name)) return setError("Use up to 48 lowercase letters, digits or underscores, starting with a letter.");
    if (explorer.some(p => p.id === name)) return setError("That project already exists.");
    const sources = sample(name, naming === "spark");
    setNaming(undefined);
    void perform("Creating", async () => {
      if (token) await request("/save", {files:sources});
      else await request("/explorer", {kind:"project", operation:"create", files:sources});
      setProjects((await request("")).projects);
      select(name, sources, {files:sources, history:[], releases:[]});
    });
  }

  function addFile(name: string) {
    if (!name) return;
    if (!/^[a-zA-Z_][a-zA-Z0-9_]*\.py$/.test(name) || name in files) return setError("Enter a new Python module name such as clean.py.");
    edit({ ...files, [name]: "def run(ctx, *inputs):\n    pass\n" });
    openFile(name);
    setNaming(undefined);
  }

  const nameInput = naming && (
    <div className="explorer-row" onBlur={e => {
      if (!e.currentTarget.contains(e.relatedTarget)) setNaming(undefined);
    }} onKeyDown={e => { if (e.key === "Escape") setNaming(undefined); }}>
      {naming === "file" ? <span className="seti" aria-hidden>{"\ue07b"}</span> : <span className="twist" aria-hidden>{"\ueab6"}</span>}
      <input autoFocus aria-label={naming === "file" ? "New Python filename" : "New project ID"}
        placeholder={naming === "file" ? "step.py" : "sample_pipeline"}
        onKeyDown={event => {
          if (event.key === "Enter") {
            const name = event.currentTarget.value.trim();
            if (naming === "file") addFile(name);
            else create(name);
          }
        }} />
      {naming !== "file" && <select aria-label="Project runtime" style={{width:84,flexShrink:0}} value={naming}
        onChange={event => {
          setNaming(event.target.value === "spark" ? "spark" : "python");
          event.target.parentElement?.querySelector("input")?.focus();
        }}>
        <option value="python">Python</option><option value="spark">PySpark</option>
      </select>}
    </div>
  );

  function changeFile(old: string, name?: string) {
    if (old === yaml || builtin) return;
    if (name === old) return rename("");
    if (name && (!/^[a-zA-Z_][a-zA-Z0-9_]{0,79}\.py$/.test(name) || name in files))
      return setError("Enter a new Python module name such as clean.py.");
    if (!name && !window.confirm("Remove " + old + " from the draft?")) return;
    const updated = {...files};
    if (name) {
      updated[name] = updated[old];
      const entry = new RegExp(`(entrypoint\\s*:\\s*["']?)${old.slice(0,-3)}:`, "g");
      updated[yaml] = updated[yaml].replace(entry, "$1"+name.slice(0,-3)+":");
    }
    delete updated[old];
    rename("");
    edit(updated);
    if (file === old) setFile(name ?? yaml);
    setMessage("Save draft to keep the file changes.");
  }

  function manageProject(project: Project, name?: string) {
    if (name === project.id) return rename("");
    if (dirty && project.id === id) return setError("Save your draft before changing this project.");
    if (name && explorer.some(p => p.id === name)) return setError("That project already exists.");
    if (!name || project.digest) {
      const warning = project.digest ? " Published DAGs will leave Airflow. Release files are backed up." +
        (name ? " Publish the renamed draft and update linked DAGs." : "") : "";
      if (!window.confirm((name ? "Rename " : "Delete ") + project.id + "?" + warning)) return;
    }
    rename("");
    void perform("Updating project", async () => {
      await request("/explorer",{kind:"project",id:project.id,operation:name ? "rename" : "delete",name});
      setProjects((await request("")).projects);
      if (project.id === id) {
        if (!name) select("",{});
        else {
          const data: Detail = await request("/"+name);
          select(name,data.files,data);
        }
      }
    });
  }

  async function action(kind: "save" | "validate" | "test" | "publish" | "run" | "rollback", digest?: string, datasetName?: string) {
    if (kind === "rollback" && !window.confirm(`Restore release ${digest} for ${id}?`)) return;
    await perform(kind, async () => {
      const data = await request("/" + kind, digest ? { id, digest } : { files, ...(datasetName && {dataset_name:datasetName}) });
      if (kind === "validate" || kind === "test") {
        if (kind === "validate" && !datasetName) {
          setDatasetSetup(true);
          setPreview(undefined);
          return;
        }
        if (kind === "validate" && datasetName) {
          setFiles(data.files);
          setDetail(old => old ? {...old, files:data.files} : old);
          setPreview(data.manifest);
          setDatasetSetup(false);
          setMessage("Dataset name saved. Storage ready in Bronze, Silver and Gold.");
          return;
        }
        if (data.files) {
          setFiles(data.files);
          setDetail(old => old ? {...old, files:data.files} : old);
          setDatasetSetup(false);
        }
        setPreview(data.manifest);
        setMessage(kind === "validate" ? "Validation passed." : JSON.stringify(data.result, null, 2) ?? "Test finished.");
        return;
      }
      setMessage(kind === "run" ? `Run submitted${data.dag_run_id ? " · " + data.dag_run_id : ""}` :
        kind === "save" ? "Draft saved." : kind === "publish" ? "Published." : "Release restored.");
      const next = data.manifest?.id ?? id;
      const [list, updated] = await Promise.all([request(""), request("/" + encodeURIComponent(next))]);
      setProjects(list.projects);
      setDetail(updated);
      setId(next);
      setFiles(updated.files);
      if (!(file in updated.files)) setFile(yaml);
      setPreview(kind === "publish" ? data.manifest : undefined);
    });
  }

  const graph = preview ?? (builtin ? releases.find(r => r.digest === current?.digest) ?? releases[0] : undefined);
  return (
    <fieldset disabled={!!busy} className="flex h-full min-w-0 flex-col text-sm">
      <dialog ref={tokenDialog} aria-labelledby="shared-api-title" className="m-auto w-[min(26rem,92vw)] rounded-xl border border-border bg-card p-5 text-foreground shadow-xl backdrop:bg-black/50">
        <form className="space-y-4" onSubmit={event => {
          event.preventDefault();
          const value = String(new FormData(event.currentTarget).get("token") ?? "").trim();
          if (!discard()) return;
          connect(value);
          tokenDialog.current?.close();
        }}>
          <div className="flex items-center justify-between"><h2 id="shared-api-title" className="font-semibold">Shared API connection</h2><button type="button" aria-label="Close" onClick={() => tokenDialog.current?.close()}><X size={16}/></button></div>
          <p className="text-xs text-muted-foreground">Connect to a shared project API using its bearer token.</p>
          <label className="block text-sm">Bearer token<input type="password" autoComplete="off" name="token" aria-label="Bearer token" required className={button+" mt-2 block w-full"}/></label>
          <div className="flex justify-end gap-2"><button type="button" className={button} onClick={() => tokenDialog.current?.close()}>Cancel</button><button className={button}>Connect</button>{token && <button type="button" className={button} onClick={() => {if(discard()){connect("");tokenDialog.current?.close();}}}>Disconnect</button>}</div>
        </form>
      </dialog>
      <div className={`grid min-h-0 flex-1 grid-rows-[auto_minmax(240px,1fr)_auto] overflow-auto lg:grid-rows-1 ${sidebarOpen ? "lg:grid-cols-[245px_minmax(0,1fr)_250px]" : "lg:grid-cols-[245px_minmax(0,1fr)]"}`}>
        <aside aria-label="Explorer" className="project-explorer max-h-52 lg:max-h-none">
          {menu.popup}
          <header>
            Explorer
            <button title="More Actions" aria-label="More Actions" popoverTarget="explorer-actions" className="tool">{"\uea7c"}</button>
            <div popover="auto" id="explorer-actions" onClick={e => e.currentTarget.hidePopover()}>
              <button onClick={() => newProject("python")}>New Python Project…</button>
              <button onClick={() => newProject("spark")}>New Python + Spark Project…</button>
              <button disabled={!id || builtin || file === yaml} onClick={() => changeFile(file)}>Delete Selected File…</button>
            </div>
          </header>
          <div className="explorer-heading" onContextMenu={e => menu.open(e,{
            "New Project": () => newProject("python"),
            "New PySpark Project": () => newProject("spark"),
          })}>
            <button className="flex flex-1 items-center" aria-expanded={treeOpen} onClick={() => setTreeOpen(!treeOpen)}>
              <span className="twist" aria-hidden>{treeOpen ? "\ueab4" : "\ueab6"}</span>Projects
            </button>
            <button title="New File…" aria-label="New File" className="tool" disabled={!id || builtin}
              onClick={() => { setTreeOpen(true); setExpanded(true); setNaming("file"); }}>{"\uea7f"}</button>
            <button title="New Project…" aria-label="New Project" className="tool" onClick={() => newProject("python")}>{"\uea80"}</button>
            <button title="Refresh Explorer" aria-label="Refresh Explorer" className="tool"
              onClick={() => perform("Refreshing", async () => setProjects((await request("")).projects))}>{"\ueb37"}</button>
            <button title="Collapse Folders in Explorer" aria-label="Collapse Folders in Explorer" className="tool"
              onClick={() => setExpanded(false)}>{"\ueac5"}</button>
          </div>
          {treeOpen && <div className="explorer-tree" onKeyDown={event => {
            const row = event.target;
            if (!(row instanceof HTMLButtonElement) || !event.key.startsWith("Arrow")) return;
            event.preventDefault();
            const rows = Array.from(event.currentTarget.querySelectorAll("button"));
            const index = rows.indexOf(row);
            if (event.key === "ArrowDown") rows[index + 1]?.focus();
            if (event.key === "ArrowUp") rows[index - 1]?.focus();
            if (event.key === "ArrowRight") {
              if (row.ariaExpanded === "false") row.click();
              else if (row.ariaExpanded === "true") rows[index + 1]?.focus();
            }
            if (event.key === "ArrowLeft") {
              if (row.ariaExpanded === "true") row.click();
              else if (!row.hasAttribute("aria-expanded")) rows.find(r => r.ariaExpanded === "true")?.focus();
            }
          }}>
            {naming !== "file" && nameInput}
            {explorer.map(p => {
              const active = p.id === id;
              const visible = active && expanded;
              if (renaming === p.id) return <InlineName key={p.id} label="Rename project" value={p.id}
                cancel={() => rename("")} submit={name => manageProject(p,name)}/>;
              return <div key={p.id}>
                <button onContextMenu={e => menu.open(e,{
                  Open: () => active ? setExpanded(true) : open(p.id),
                  "New File": p.builtin ? undefined : () => {
                    if (active) { setExpanded(true); setNaming("file"); }
                    else if (!dirty) void perform("Opening",async () => {
                      const data: Detail = await request("/"+p.id);
                      select(p.id,data.files,data);
                      setNaming("file");
                    });
                    else setError("Save the current draft first.");
                  },
                  "New Project": () => newProject("python"),
                  Rename: p.builtin || token ? undefined : () => rename(p.id),
                  Delete: p.builtin || token ? undefined : () => manageProject(p),
                })} onClick={() => active ? setExpanded(!expanded) : open(p.id)} aria-expanded={visible}
                  title={`${p.id} · ${p.version}${p.builtin ? " · Built-in" : ""}`} className="explorer-row">
                  <span className="twist" aria-hidden>{visible ? "\ueab4" : "\ueab6"}</span>
                  <span className="truncate">{p.id}</span>
                </button>
                {visible && <div className="explorer-files">
                  {naming === "file" && nameInput}
                  {Object.keys(files).sort((a,b) => a.localeCompare(b)).map(name => (
                    renaming === name ? <InlineName key={name} label="Rename file" value={name}
                      cancel={() => rename("")} submit={value => changeFile(name,value)}/> :
                    <button key={name} onContextMenu={e => menu.open(e,{
                      Open: () => openFile(name),
                      Rename: builtin || name === yaml ? undefined : () => rename(name),
                      Delete: builtin || name === yaml ? undefined : () => changeFile(name),
                    })} onClick={() => openFile(name)} aria-current={file === name ? "page" : undefined}
                      title={name} className="explorer-row">
                      <span className={name === yaml ? "seti yaml" : "seti"} aria-hidden>{name === yaml ? "\ue0a7" : "\ue07b"}</span>
                      <span className="truncate">{name}</span>
                      {files[name] !== detail?.files[name] && <span aria-label="Modified" className="ml-auto text-[9px]">●</span>}
                    </button>
                  ))}
                </div>}
              </div>;
            })}
          </div>}
        </aside>
        <section className="flex min-h-0 min-w-0 flex-col">
          {!id ? <p className="m-auto p-5 text-muted-foreground">Open a project or choose a starter. Python runs locally. Spark also requires PySpark and Java.</p> : <>
            <div className="flex min-h-12 items-center gap-1.5 border-b border-border px-3 py-2">
              <strong className="mr-auto truncate text-xs text-muted-foreground">{id}</strong>
              <button type="button" title="Save draft" aria-label="Save draft" className={button} disabled={!dirty || !!busy || builtin} onClick={() => action("save")}><Save size={15}/></button>
              <button type="button" title="Validate project" aria-label="Validate project" className={button} disabled={!!busy || builtin} onClick={() => {setDatasetSetup(false); void action("validate");}}><ShieldCheck size={15}/></button>
              {!token && <button type="button" title="Test project" aria-label="Test project" className={button} disabled={!!busy || builtin} onClick={() => {if(window.confirm("Test this project?")) void action("test");}}><Play size={15}/></button>}
              {!token && <button type="button" title="Publish project" aria-label="Publish project" className={button} disabled={!!busy || !preview || preview.id !== id} onClick={() => action("publish")}><Cloud size={15}/></button>}
              <button type="button" title="New project" aria-label="New project" className={button} disabled={!!busy} onClick={() => newProject("python")}><FolderPlus size={15}/></button>
              <button type="button" title="Shared API settings" aria-label="Shared API settings" className={button} onClick={() => tokenDialog.current?.showModal()}><KeyRound size={15}/></button>
              <button type="button" title={sidebarOpen ? "Hide details" : "Show details"} aria-label={sidebarOpen ? "Hide details" : "Show details"} className={button} aria-expanded={sidebarOpen} aria-controls="project-details" onClick={() => setSidebarOpen(open => !open)}>{sidebarOpen ? <PanelRightClose size={15}/> : <PanelRightOpen size={15}/>}</button>
              {builtin ? "Read-only" : <>
                {dirty && <small>Unsaved</small>}
              </>}
            </div>
            {datasetSetup && <form className="flex flex-wrap items-center gap-2 border-y border-border p-3" onSubmit={event => {
              event.preventDefault();
              void action("validate", undefined, String(new FormData(event.currentTarget).get("dataset")));
            }}>
              <label>Ingested dataset name <input autoFocus required name="dataset" placeholder={id}
                pattern="[a-z][a-z0-9_]{0,47}" className={button}/></label>
              <button className={button}>Prepare storage and finish validation</button>
              <button type="button" className={button} onClick={() => setDatasetSetup(false)}>Cancel</button>
              <p className="w-full text-xs text-muted-foreground">Sets up Bronze, Silver and Gold project folders and Airflow write permissions.</p>
            </form>}
            <div role="tablist" aria-label="Open project files" className="flex min-h-9 overflow-x-auto border-b border-border bg-muted/40">
              {openFiles.map(name => <div key={name} role="presentation" className={`flex shrink-0 items-center border-r border-border ${file === name ? "bg-background" : "text-muted-foreground"}`}>
                <button role="tab" aria-selected={file === name} title={name} className="max-w-44 truncate px-3 py-2 text-xs" onClick={() => setFile(name)}>{name}{files[name] !== detail?.files[name] && <span className="ml-1" aria-label="Unsaved">●</span>}</button>
                <button type="button" title={`Close ${name}`} aria-label={`Close ${name}`} className="mr-1 rounded px-1 text-muted-foreground hover:bg-muted" onClick={() => closeFile(name)}>×</button>
              </div>)}
            </div>
            <div className="min-h-32 flex-1 overflow-hidden bg-background text-foreground" onKeyDownCapture={event => {
              if ((event.ctrlKey || event.metaKey) && event.key.toLowerCase() === "s") {
                event.preventDefault();
                if (!busy && !builtin && dirty && !event.repeat) void action("save");
              }
            }}>
              {file ? <Suspense fallback="Loading editor…">
                <Editor key={id} project={id} path={`file:///projects/${id}/${file}`}
                  language={file === yaml ? "yaml" : "python"}
                  value={files[file] ?? ""} onChange={value => edit({ ...files, [file]: value ?? "" })}
                  options={{
                    ariaLabel: file, automaticLayout: true, readOnly: builtin || !!busy,
                    fontSize: 14, lineHeight: 21, padding: { top: 10 },
                    tabSize: file === yaml ? 2 : 4, insertSpaces: true, detectIndentation: false,
                    minimap: { enabled: true, maxColumn: 70 }, scrollBeyondLastLine: false,
                    guides: { bracketPairs: true }, bracketPairColorization: { enabled: true },
                  }} />
              </Suspense> : <p className="p-4 text-xs text-muted-foreground">No file is open.</p>}
            </div>
          </>}
        </section>
        <aside id="project-details" hidden={!sidebarOpen} className="max-h-52 space-y-5 overflow-auto border-l border-border p-3 text-xs lg:max-h-none">
          <section><h2 className={heading}>DAG preview</h2>
            {graph ? graph.steps.map(step => <div key={step.id} className="mb-2 break-all rounded border border-border p-2">
              <div>{step.depends_on?.join(", ") || "Start"} → <strong>{step.id}</strong></div>
              <span className="text-muted-foreground">{step.layer} · {step.runtime} {step.compute_profile}</span>
            </div>) : "Validate to preview dependencies."}
          </section>
          <section><h2 className={heading}>Releases</h2>
            {!releases.length && "No releases yet."}
            {releases.map(({ digest, version }) => digest && <div key={digest} className="mb-3">
              <p title={digest} className="mb-1 font-mono">v{version} · {digest.slice(0, 10)} {current?.digest === digest && "· Active"}</p>
              <button className={button} disabled={dirty} onClick={() => action("run", digest)}>Run</button>{" "}
              {!builtin && digest !== current?.digest && <button className={button} disabled={dirty} onClick={() => action("rollback", digest)}>Rollback</button>}
            </div>)}
          </section>
          <section><h2 className={heading}>Run history</h2>
            {detail && <button className={button} disabled={dirty} onClick={() => open(id)}>Refresh</button>}
            <RunHistory history={detail?.history ?? []} />
          </section>
        </aside>
      </div>
      {(busy || message || error) && <div className="max-h-32 overflow-auto border-t border-border p-3 text-xs">
        <pre role="status" className="whitespace-pre-wrap break-all">{busy ? busy + "…" : message}</pre>
        {error && <p role="alert" className="text-status-failed">{error}</p>}
      </div>}
    </fieldset>
  );
}
