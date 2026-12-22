import { useEffect, useState } from "react";
import { apiUrl } from "@/lib/pipeline-types";

type Settings = {
  airflow_api_url: string; airflow_username: string; password_saved: boolean;
  executor: string; spark_master: string; spark_driver_host: string;
  provider: string;
  providers: Record<string, { model: string; needs_key: boolean; key_saved: boolean }>;
};

async function request(body?: FormData) {
  const response = await fetch(apiUrl("/api/settings"), body ? {
    method: "POST", headers: { "Content-Type": "application/json" },
    body: JSON.stringify(Object.fromEntries(body)),
  } : { cache: "no-store" });
  const result = await response.json();
  if (!response.ok) throw new Error(result.error || "Settings unavailable");
  return result as Settings;
}

const input = "mt-2 block w-full rounded-md border border-input bg-background px-3 py-2 text-sm text-foreground";
const card = "space-y-4 rounded-lg border border-border bg-card p-5";
const secret = (saved: boolean) => saved ? "Saved • leave blank to keep" : "Not configured";

export function SettingsView({ onSaved }: { onSaved: () => void }) {
  const [settings, setSettings] = useState<Settings>();
  const [provider, select] = useState("offline");
  const [message, report] = useState("");
  const [saving, busy] = useState(false);
  useEffect(() => {
    request().then(data => { setSettings(data); select(data.provider); }).catch(e => report(e.message));
  }, []);
  if (!settings) return <p className="mb-5 text-sm" role="status">{message || "Loading settings…"}</p>;
  const ai = settings.providers[provider];
  return <form className="mb-6 space-y-4 text-sm [&_label]:block" onSubmit={async event => {
    event.preventDefault();
    const form = event.currentTarget;
    busy(true);
    report("");
    try {
      const updated = await request(new FormData(form));
      setSettings(updated);
      form.querySelectorAll<HTMLInputElement>('input[type=password]').forEach(field => field.value = "");
      report("Settings saved");
      onSaved();
    } catch (e) {
      report(e instanceof Error ? e.message : "Could not save settings");
    } finally { busy(false); }
  }}>
    <fieldset disabled={saving} className="grid gap-4 xl:grid-cols-3">
      <section className={card}>
        <h2 className="font-semibold">Airflow</h2>
        <label>API URL<input className={input} name="airflow_api_url" type="url" required defaultValue={settings.airflow_api_url}/></label>
        <label>Username<input className={input} name="airflow_username" required defaultValue={settings.airflow_username}/></label>
        <label>Password<input className={input} name="airflow_password" type="password" autoComplete="new-password" placeholder={secret(settings.password_saved)}/></label>
      </section>
      <section className={card}>
        <h2 className="font-semibold">Spark</h2>
        <label>Silver and Gold default<select className={input} name="executor" defaultValue={settings.executor}>
          <option value="local">Local CPU</option><option value="spark">Apache Spark</option>
        </select></label>
        <label>Master<input className={input} name="spark_master" required defaultValue={settings.spark_master} placeholder="spark://spark-master:7077"/></label>
        <label>Driver host<input className={input} name="spark_driver_host" defaultValue={settings.spark_driver_host} placeholder="Required for a Spark cluster"/></label>
      </section>
      <section className={card}>
        <h2 className="font-semibold">AI agents</h2>
        <label>Default provider<select className={input} name="provider" value={provider} onChange={e => select(e.target.value)}>
          <option value="offline">Offline</option>
          {Object.keys(settings.providers).map(p => <option key={p} value={p}>{p === "openai" ? "OpenAI" : p[0].toUpperCase()+p.slice(1)}</option>)}
        </select></label>
        {ai && <div key={provider} className="space-y-4">
          <label>Model<input className={input} name="model" defaultValue={ai.model} required/></label>
          {ai.needs_key && <label>API key<input className={input} name="api_key" type="password" autoComplete="new-password" required={!ai.key_saved} placeholder={secret(ai.key_saved)}/></label>}
          {ai.needs_key && <p className="text-xs text-muted-foreground">Agent requests send prompts and run summaries to this provider.</p>}
        </div>}
      </section>
    </fieldset>
    <div className="flex flex-wrap items-center justify-end gap-3">
      <span className="mr-auto text-xs text-muted-foreground">Credentials are stored locally on the dashboard server.</span>
      <span role="status">{message}</span>
      <button disabled={saving} className="rounded-md bg-primary px-4 py-2 font-medium text-primary-foreground">{saving ? "Saving…" : "Save settings"}</button>
    </div>
  </form>;
}
