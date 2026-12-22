import {
  Activity,
  AudioLines,
  CheckCircle2,
  Clock,
  HelpCircle,
  HeartPulse,
  Image,
  Loader2,
  MinusCircle,
  XCircle,
  type LucideIcon,
} from "lucide-react";

export function StateBadge({ state }: { state: string | null | undefined }) {
  const key = (state || "unknown").toLowerCase();
  const isRunning = key === "running" || key === "restarting";
  const isSuccess = key === "success" || key === "succeeded";
  const isFailed = key === "failed" || key === "upstream_failed";
  const isQueued = key === "queued" || key === "scheduled" || key === "up_for_retry" || key === "deferred";

  const Icon = isRunning
    ? Loader2
    : isSuccess
      ? CheckCircle2
      : isFailed
        ? XCircle
        : isQueued
          ? Clock
          : key === "skipped"
            ? MinusCircle
            : HelpCircle;

  const tone = isRunning
    ? "bg-status-running/10 text-status-running border-status-running/25"
    : isSuccess
      ? "bg-status-success/10 text-status-success border-status-success/25"
      : isFailed
        ? "bg-status-failed/10 text-status-failed border-status-failed/25"
        : isQueued
          ? "bg-status-queued/10 text-status-queued border-status-queued/25"
          : "bg-muted text-muted-foreground border-border";

  return (
    <span className={`inline-flex items-center gap-1.5 rounded-full border px-2 py-0.5 text-xs font-medium capitalize ${tone}`}>
      <Icon className={`size-3.5 ${isRunning ? "animate-spin" : ""}`} />
      <span>{key.replaceAll("_", " ")}</span>
    </span>
  );
}

export function ModalityIcon({ modality, className = "size-4" }: { modality: string; className?: string }) {
  if (modality === "ppg") return <HeartPulse className={className} />;
  if (modality === "audio") return <AudioLines className={className} />;
  if (modality === "image") return <Image className={className} />;
  return <Activity className={className} />;
}

export function LayerBadge({ layer }: { layer: string }) {
  const key = layer.toLowerCase();
  const tone =
    key === "bronze"
      ? "bg-layer-bronze/12 text-layer-bronze border-layer-bronze/25"
      : key === "silver"
        ? "bg-layer-silver/12 text-layer-silver border-layer-silver/25"
        : "bg-layer-gold/12 text-layer-gold border-layer-gold/25";

  return (
    <span className={`inline-flex items-center rounded-md border px-2 py-0.5 font-mono text-[11px] font-medium uppercase tracking-wider ${tone}`}>
      {layer}
    </span>
  );
}

export function MetricCard({
  icon: Icon,
  label,
  value,
  foot,
  accent = "primary",
  progress,
  compact = false,
}: {
  icon: LucideIcon;
  label: string;
  value: string;
  foot: string;
  accent?: "primary" | "bronze" | "silver" | "gold" | "failed";
  progress?: number;
  compact?: boolean;
}) {
  const iconTone =
    accent === "bronze"
      ? "text-layer-bronze bg-layer-bronze/10"
      : accent === "silver"
        ? "text-layer-silver bg-layer-silver/10"
        : accent === "gold"
          ? "text-layer-gold bg-layer-gold/10"
          : accent === "failed"
            ? "text-status-failed bg-status-failed/10"
            : "text-primary bg-primary/10";

  const barTone =
    accent === "bronze"
      ? "bg-layer-bronze"
      : accent === "silver"
        ? "bg-layer-silver"
        : accent === "gold"
          ? "bg-layer-gold"
          : accent === "failed"
            ? "bg-status-failed"
            : "bg-primary";

  return (
    <div className={`flex flex-col justify-between rounded-lg border border-border bg-card ${compact ? "p-2 sm:p-3" : "p-4"}`}>
      <div className="flex items-center justify-between gap-2">
        <span className="text-[11px] font-semibold uppercase tracking-wider text-muted-foreground">
          {label}
        </span>
        <span className={`flex items-center justify-center rounded-md ${compact ? "size-6" : "size-7"} ${iconTone}`}>
          <Icon className="size-3.5" />
        </span>
      </div>
      <div className={compact ? "mt-1 sm:mt-2" : "mt-3"}>
        <div className={`tabular-nums font-semibold tracking-tight text-foreground ${compact ? "text-lg sm:text-xl" : "text-2xl"}`}>
          {value}
        </div>
        <p className={compact ? "mt-0.5 line-clamp-2 text-[10px] leading-tight text-muted-foreground sm:text-[11px]" : "mt-1 text-xs text-muted-foreground"}>{foot}</p>
      </div>
      {typeof progress === "number" && (
          <div className={`${compact ? "mt-2" : "mt-3"} h-1.5 w-full overflow-hidden rounded-full bg-muted`}>
          <div
            className={`h-full rounded-full transition-all ${barTone}`}
            style={{ width: `${Math.max(0, Math.min(100, progress))}%` }}
          />
        </div>
      )}
    </div>
  );
}
