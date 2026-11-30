import { useEffect, useRef, useState } from "react";
import { fmt, type SignalData } from "@/lib/pipeline-types";

type PlotTrace = {
  x: number[];
  y: (number | null)[];
  type: "scatter";
  mode: "lines";
  name: string;
  line: { color: string; width: number };
  connectgaps: boolean;
};

declare global {
  interface Window {
    Plotly?: {
      react: (node: HTMLElement, data: PlotTrace[], layout: Record<string, unknown>, config: Record<string, unknown>) => Promise<unknown>;
      purge: (node: HTMLElement) => void;
    };
  }
}

export function SignalChart({ signal }: { signal: SignalData }) {
  const [channel, setChannel] = useState(signal.channels[0] ?? "");
  const [chartError, setChartError] = useState("");
  const chartRef = useRef<HTMLDivElement>(null);
  useEffect(() => {
    setChannel(signal.channels[0] ?? "");
  }, [signal]);
  useEffect(() => {
    const node = chartRef.current;
    if (!node || !channel || !signal.samples.length) return;
    if (!window.Plotly) {
      setChartError("Plotly could not load. Check the browser connection and reload the dashboard.");
      return;
    }
    setChartError("");
    const trace: PlotTrace = {
      x: signal.samples.map((point) => Number(point["t"]) || 0),
      y: signal.samples.map((point) => point[channel] ?? null),
      type: "scatter",
      mode: "lines",
      name: channel,
      line: { color: "#3979e8", width: 1.5 },
      connectgaps: false,
    };
    void window.Plotly.react(node, [trace], {
      autosize: true,
      height: 260,
      margin: { t: 18, r: 16, b: 48, l: 54 },
      paper_bgcolor: "rgba(0,0,0,0)",
      plot_bgcolor: "rgba(0,0,0,0)",
      font: { family: "IBM Plex Sans, sans-serif", size: 11, color: "#748198" },
      xaxis: { title: { text: "Time (s)" }, gridcolor: "rgba(140,155,180,.18)" },
      yaxis: { title: { text: channel }, gridcolor: "rgba(140,155,180,.18)" },
      showlegend: false,
      uirevision: `${channel}-${signal.format}`,
    }, { responsive: true, displaylogo: false, scrollZoom: true }).catch(() => {
      setChartError("Plotly could not render this signal.");
    });
    return () => window.Plotly?.purge(node);
  }, [signal, channel]);

  const sourceLabel = signal.track_name
    ? `VitalDB · ${signal.track_name} · case ${signal.case_id ?? "—"}`
    : signal.signal_role === "ppg"
      ? "BUT PPG · PPG waveform"
      : "Signal waveform";

  return (
    <div className="rounded-lg border border-border bg-background p-4">
      <div className="flex flex-wrap items-start justify-between gap-2">
        <div>
          <h4 className="text-sm font-semibold text-foreground">{sourceLabel}</h4>
          <p className="mt-0.5 font-mono text-xs text-muted-foreground">
            {signal.format.toUpperCase()} · {signal.sampling_rate ? `${fmt(signal.sampling_rate)} Hz` : "rate N/A"} · {signal.samples.length ? `${(Number(signal.samples.at(-1)?.["t"]) || 0).toFixed(1)}s window` : "no samples"}
          </p>
        </div>
        <span className="rounded-md bg-muted px-2 py-0.5 font-mono text-xs text-muted-foreground">
          {fmt(signal.samples.length)} samples
        </span>
      </div>

      {signal.channels.length > 0 && (
        <div className="mt-3 flex flex-wrap gap-1.5">
          {signal.channels.map((ch) => (
            <button
              key={ch}
              type="button"
              onClick={() => setChannel(ch)}
              className={`rounded-md border px-2.5 py-1 font-mono text-xs font-medium transition-colors ${
                channel === ch
                  ? "border-primary bg-primary text-primary-foreground"
                  : "border-border bg-card text-muted-foreground hover:text-foreground"
              }`}
            >
              {ch}
            </button>
          ))}
        </div>
      )}

      {signal.samples.length ? (
        <div className="mt-4 overflow-hidden rounded-md border border-border bg-card p-3">
          <div ref={chartRef} className="h-64 w-full" role="img" aria-label={`${channel} waveform plotted with Plotly`} />
          {chartError && <div role="status" className="py-3 text-center text-xs text-status-failed">{chartError}</div>}
        </div>
      ) : (
        <div className="mt-4 rounded-md border border-dashed border-border p-8 text-center text-sm text-muted-foreground">
          No signal samples are available for this channel.
        </div>
      )}
    </div>
  );
}
