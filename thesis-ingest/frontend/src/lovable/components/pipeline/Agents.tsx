import { useEffect, useRef, useState } from "react";
import { Activity, ArrowLeft, ArrowRight, BarChart3, Bot, Clock, FileText, GitCompare, Grid2X2, History, LoaderCircle, Plus, Send, Settings2, X } from "lucide-react";
import { ml } from "@/lib/ml";

type Scope = { dataset: string; version: string };
type Draft = { name: string; description?: string; icon?: string; instructions: string; tools: string[]; scope?: Scope; provider?: string; model?: string };
type Agent = Draft & { id: string };
type Stats = { n: number; min: number; mean: number; max: number };
type Turn = Scope & { id: string; thread?: string; agent_id?: string; agent: string; provider: string; model?: string;
  question: string; answer: string; proposal: string; aggregates?: Record<string, number | Record<string, number | Stats>> };
type Data = { default_provider?: string; agents: Agent[]; scopes: Scope[]; providers: string[]; models: Record<string,string>; tools: string[]; history: Turn[] };
const icons: Record<string, typeof Bot> = { health: Activity, quality: BarChart3, speed: Clock, coverage: Grid2X2, compare: GitCompare, summary: FileText, bot: Bot };
const prompts: Record<string,string> = {
  status: "How many runs succeeded or failed?", metrics: "What are the mean scores and their ranges?",
  duration: "What was the maximum runtime?", algorithms: "Which algorithms have been tried?",
};
const input = "mt-1 block w-full min-w-0 rounded-md border border-border bg-background px-3 py-2 text-sm";
const btn = "inline-flex shrink-0 items-center justify-center gap-2 rounded-md border border-border p-2 text-sm hover:bg-muted disabled:opacity-50";
const primary = btn + " bg-primary text-primary-foreground hover:bg-primary/90";
const label = (s?: Scope) => s ? s.dataset + " · " + s.version : "No experiments";
const threadId = (t: Turn) => t.thread || t.id;

function Response({ turn }: { turn: Turn }) {
  return <article className="space-y-3 text-sm">
    <p className="ml-auto w-fit max-w-[90%] whitespace-pre-wrap rounded-xl bg-primary/10 px-4 py-3">{turn.question}</p>
    <h3 className="flex items-center gap-2 font-semibold"><Bot className="size-4 text-primary"/>{turn.agent}
      <span className="text-xs font-normal text-muted-foreground">{turn.provider}</span></h3>
    <p className="whitespace-pre-wrap leading-relaxed">{turn.answer}</p>
    {Object.entries(turn.aggregates ?? {}).map(([tool, values]) => {
      if (typeof values === "number" || !Object.keys(values).length) return null;
      const stats = tool === "metrics" || tool === "duration";
      return <div key={tool} className="overflow-auto rounded-lg border border-border p-3 text-xs">
        <h4 className="mb-2 font-semibold capitalize">{tool}</h4>
        <table className="w-full text-left tabular-nums">
          {stats && <thead><tr>{["Measure","Runs","Min","Mean","Max"].map(k => <th className="pr-3" key={k}>{k}</th>)}</tr></thead>}
          <tbody>{Object.entries(values).map(([key,v]) => <tr key={key}>
            <td className="py-1 pr-3">{key}</td>
            {typeof v === "number" ? <><td className="w-full"><progress className="w-full accent-primary" value={v} max={Number(turn.aggregates?.runs) || 1}/></td><td className="pl-2">{v}</td></>
              : [v.n,v.min,v.mean,v.max].map((n,i) => <td className="pr-3" key={i}>{Number(n.toPrecision(4))}</td>)}
          </tr>)}</tbody>
        </table>
      </div>;
    })}
    <p className="border-l-2 border-primary pl-3 text-xs text-muted-foreground">{turn.proposal}</p>
  </article>;
}

export function Agents() {
  const [data,setData] = useState<Data>();
  const [error,setError] = useState("");
  const [selected,select] = useState("");
  const [retry,reload] = useState(0);
  useEffect(() => {
    let live = true;
    ml<Data>("agents").then(d => { if (live) setData(d); }).catch(e => { if (live) setError(String(e)); });
    return () => { live = false; };
  },[retry]);
  if (!data) return <div className="p-6">{error ? <>{error} <button className={btn} onClick={() => reload(retry+1)}>Retry</button></> : "Loading agents…"}</div>;
  if (selected) return <Workspace key={selected} data={data} agent={data.agents.find(a => a.id === selected)}
    back={() => select("")} publish={a => { setData({...data, agents:[...data.agents,a]}); select(a.id); }}
    append={turn => setData(prev => prev && {...prev,history:[turn,...prev.history]})}/>;
  return <main className="mx-auto h-full max-w-6xl overflow-auto p-4 sm:p-6">
    <header className="mb-6 flex items-center justify-between gap-3">
      <div><h1 className="text-2xl font-semibold">Agents</h1><p className="text-sm text-muted-foreground">Explore your experiments by dataset and version.</p></div>
      <button className={primary} onClick={() => select("new")}><Plus className="size-4"/>Create agent</button>
    </header>
    <div className="grid gap-4 sm:grid-cols-2 xl:grid-cols-3">{data.agents.map(a => {
      const Icon = icons[a.icon || a.id] || Bot;
      return <button key={a.id} onClick={() => select(a.id)} className="group flex min-h-56 flex-col items-start rounded-xl border border-border bg-card p-5 text-left transition-colors hover:border-primary/60 hover:bg-accent/30">
        <span className="rounded-lg bg-primary/10 p-3 text-primary"><Icon className="size-5"/></span>
        <span className="mb-1 mt-4 break-all text-base font-semibold">{a.name}</span>
        <span className="mb-5 line-clamp-2 text-sm text-muted-foreground">{a.description || a.instructions}</span>
        <span className="mt-auto flex w-full items-center justify-between border-t border-border pt-3 text-xs font-medium text-muted-foreground group-hover:text-primary">Open agent<ArrowRight className="size-4"/></span>
      </button>;
    })}</div>
  </main>;
}

function Workspace({data,agent,back,publish,append}: {data:Data; agent?:Agent; back:()=>void; publish:(a:Agent)=>void; append:(t:Turn)=>void}) {
  const [draft,edit] = useState<Draft>(agent ?? {name:"",instructions:"",tools:["status"],icon:"bot"});
  const [scope,setScope] = useState<Scope | undefined>(agent?.scope ?? data.scopes[0]);
  const [provider,setProvider] = useState(agent?.provider || data.default_provider || "offline");
  const [model,setModel] = useState(agent?.model || "");
  const [side,toggle] = useState<"history"|"settings"|null>(null);
  const [thread,open] = useState("");
  const [question,write] = useState("");
  const [preview,setPreview] = useState<Turn>();
  const [error,setError] = useState("");
  const [busy,setBusy] = useState(false);
  const messages = useRef<HTMLDivElement>(null);
  const history = data.history.filter(t => agent && (t.agent_id ? t.agent_id === agent.id : t.agent === agent.name));
  const recent = [...new Map(history.map(t => [threadId(t),t])).values()];
  const turns = agent ? history.filter(t => threadId(t) === thread).reverse() : preview ? [preview] : [];
  useEffect(() => { if (messages.current) messages.current.scrollTop = messages.current.scrollHeight; },[thread,turns.length,busy]);
  function reset() { open(""); write(""); setPreview(undefined); setError(""); }
  function resume(t:Turn) {
    reset(); open(threadId(t)); setScope({dataset:t.dataset,version:t.version});
    setProvider(t.provider); setModel(t.model || ""); toggle(null);
  }
  async function send(save=false) {
    if (busy) return;
    if (!save && provider !== "offline" && !window.confirm("Send the question, instructions, aggregate results and up to four previous exchanges to " + provider + "?")) return;
    setBusy(true); setError("");
    try {
      const config = {...draft,provider,model};
      if (save) {
        publish(await ml<Agent>("agents", config));
        return;
      }
      const result = await ml<Turn>(agent ? "agents/ask" : "agents/preview", {
        ...config, agent:agent?.id, ...scope, thread, question, confirmed:true,
      });
      if (agent) { append(result); open(threadId(result)); write(""); }
      else setPreview(result);
    } catch (e) { setError(String(e)); }
    finally { setBusy(false); }
  }
  const settings = <fieldset disabled={busy} className="min-w-0 space-y-4 text-sm">
    {!agent && <>
      <label className="block">Name<input className={input} maxLength={80} value={draft.name} onChange={e=>edit({...draft,name:e.target.value})}/></label>
      <div className="flex flex-wrap gap-1">{Object.entries(icons).map(([key,Icon]) =>
        <button key={key} aria-label={key} aria-pressed={draft.icon===key} className={draft.icon===key ? primary : btn} onClick={()=>edit({...draft,icon:key})}><Icon className="size-4"/></button>)}</div>
      <label className="block">Description<input className={input} maxLength={180} value={draft.description ?? ""} onChange={e=>edit({...draft,description:e.target.value})}/></label>
      <label className="block">Instructions<textarea rows={4} maxLength={2000} className={input} value={draft.instructions} onChange={e=>edit({...draft,instructions:e.target.value})}/></label>
    </>}
    <label className="block">Dataset version<select disabled={!!agent?.scope} className={input} value={label(scope)} onChange={e=>{
      const next = data.scopes.find(s=>label(s)===e.target.value);
      reset(); setScope(next); if(draft.scope) edit({...draft,scope:next});
    }}>{data.scopes.map(s=><option key={label(s)}>{label(s)}</option>)}</select></label>
    {!agent && <label className="block"><input type="checkbox" disabled={!scope} checked={!!draft.scope} onChange={e=>edit({...draft,scope:e.target.checked ? scope : undefined})}/> Limit access to this version</label>}
    <label className="block">Provider<select className={input} value={provider} onChange={e=>{reset();setProvider(e.target.value);setModel("");}}>
      {data.providers.map(p=><option key={p}>{p}</option>)}</select></label>
    {provider !== "offline" && <label className="block">Model<input className={input} maxLength={100} placeholder={data.models?.[provider] || "Server default"} value={model} onChange={e=>{open("");setModel(e.target.value);}}/></label>}
    <div className="space-y-2"><h3 className="font-medium">Read-only tools</h3>
      {(agent?.tools ?? data.tools).map(tool=><label className="block capitalize" key={tool}>
        <input type="checkbox" disabled={!!agent} checked={draft.tools.includes(tool)} onChange={e=>edit({...draft,tools:e.target.checked ? [...draft.tools,tool] : draft.tools.filter(t=>t!==tool)})}/> {tool}
      </label>)}
    </div>
    {!agent && <button className={primary} onClick={()=>void send(true)}>Save and publish</button>}
  </fieldset>;

  return <div className="flex h-full min-h-0 flex-col text-sm">
    <header className="flex shrink-0 items-center gap-2 border-b border-border p-3">
      <button className={btn} onClick={back} disabled={busy}><ArrowLeft className="size-4"/>Agents</button>
      {agent && <button className={btn} title="Chat history" aria-label="Chat history" aria-expanded={side==="history"} onClick={()=>toggle(side==="history"?null:"history")}><History className="size-4"/></button>}
      <h1 className="min-w-0 flex-1 truncate font-semibold">{agent?.name || "Create agent"}</h1>
      {agent && <button className={btn} disabled={busy} onClick={()=>{reset();toggle(null);}}><Plus className="size-4"/>New chat</button>}
      <button className={agent ? btn : btn+" lg:hidden"} aria-expanded={side==="settings"} aria-label="Agent settings" title="Agent settings" onClick={()=>toggle(side==="settings"?null:"settings")}><Settings2 className="size-4"/></button>
    </header>
    <div className="relative flex min-h-0 flex-1">
      {agent && side==="history" && <aside className="absolute inset-y-0 left-0 z-10 w-64 max-w-full overflow-auto border-r border-border bg-card p-3 lg:static">
        <h2 className="mb-3 font-semibold">Recent chats</h2>
        {!recent.length && <p>No conversations yet.</p>}
        {recent.map(t=><button key={threadId(t)} disabled={busy} className="block w-full rounded-md p-2 text-left hover:bg-muted aria-current:bg-accent" aria-current={threadId(t)===thread} onClick={()=>resume(t)}>
          <span className="block truncate">{t.question}</span><span className="text-xs text-muted-foreground">{label(t)}</span>
        </button>)}
      </aside>}
      <aside className={(side==="settings" ? "absolute inset-y-0 right-0 z-10 lg:static " : agent ? "hidden " : "hidden lg:block ")+"order-last w-80 max-w-full shrink-0 overflow-auto border-l border-border bg-card p-4"}>
        <div className="mb-4 flex items-center justify-between"><h2 className="font-semibold">{agent?"Settings":"Agent configuration"}</h2>
          <button aria-label="Close settings" className={agent?btn:btn+" lg:hidden"} onClick={()=>toggle(null)}><X className="size-4"/></button></div>
        {settings}
        {error && <p className="mt-2 text-destructive">{error}</p>}
      </aside>
      <section className="flex min-w-0 flex-1 flex-col">
        <button className="shrink-0 truncate p-3 text-xs text-muted-foreground hover:text-primary" onClick={()=>toggle("settings")}>
          {agent ? "Dataset" : "Test agent"} · {label(scope)} · {provider}
        </button>
        <div ref={messages} className="min-h-0 flex-1 overflow-auto overscroll-contain">
          <div className="mx-auto flex min-h-full max-w-3xl flex-col gap-6 break-words p-4">
            {!turns.length && !busy && <div className="my-auto space-y-4 text-center">
              <Bot className="mx-auto size-10 text-primary"/>
              <h2 className="text-xl font-semibold">{agent?.name || "Try your agent"}</h2>
              <p className="text-muted-foreground">{draft.description || draft.instructions || "Configure your agent, then preview its answers before publishing."}</p>
              {!agent && <button className={btn+" lg:hidden"} onClick={()=>toggle("settings")}>Configure agent</button>}
              <div className="flex flex-wrap justify-center gap-2">{draft.tools.map(t=><button key={t} className={btn} onClick={()=>write(prompts[t])}>{prompts[t]}</button>)}</div>
            </div>}
            {turns.map(t=><Response key={t.id} turn={t}/>)}
            {busy && <p role="status" className="flex items-center gap-2"><LoaderCircle className="size-4 animate-spin"/>Working…</p>}
          </div>
        </div>
        <form className="mx-auto w-full max-w-3xl shrink-0 p-3" onSubmit={e=>{e.preventDefault();void send();}}>
          {error && <p role="alert" className="mb-2 break-words text-destructive">{error}</p>}
          <div className="flex items-end gap-2 rounded-xl border border-border bg-card p-2 focus-within:border-primary">
            <textarea required maxLength={2000} disabled={busy || !scope} rows={2} className="min-w-0 flex-1 resize-none bg-transparent p-2 outline-none"
              placeholder={scope?"Ask about your experiments…":"Complete an experiment to start chatting"} aria-label="Question" value={question} onChange={e=>write(e.target.value)}
              onKeyDown={e=>{if(e.key==="Enter"&&!e.shiftKey&&!e.nativeEvent.isComposing){e.preventDefault();e.currentTarget.form?.requestSubmit();}}}/>
            <button className={primary} aria-label="Send question" disabled={busy||!scope||!question.trim()}><Send className="size-4"/></button>
          </div>
          <p className="mt-2 text-center text-xs text-muted-foreground">{provider==="offline"?"Offline summaries use selected tools and aggregate statistics.":"Only aggregate results and conversation text are shared after confirmation."}</p>
        </form>
      </section>
    </div>
  </div>;
}
