import { useEffect, useState } from "react";
import { ChevronLeft, ChevronRight, ExternalLink, FileText, Loader2, Search, X } from "lucide-react";
import {
  apiUrl,
  fmt,
  formatBytes,
  type DatasetFile,
  type DatasetRecord,
  type Overview,
  type SignalData,
} from "@/lib/pipeline-types";
import { SignalChart } from "./SignalChart";
import { ModalityIcon } from "./StatusBadge";

function ohifUrl(studyUid: string): string {
  const hostname = window.location.hostname;
  const host = hostname === "tauri.localhost" || !hostname ? "localhost" : hostname;
  return `http://${host}:3000/viewer?StudyInstanceUIDs=${encodeURIComponent(studyUid)}`;
}

export function BronzeCatalogView({
  data,
  query,
  selected,
  setSelected,
}: {
  data: Overview;
  query: string;
  selected: string;
  setSelected: (id: string) => void;
}) {
  const [view, setView] = useState<"datasets" | "records">("datasets");
  const [records, setRecords] = useState<DatasetRecord[]>([]);
  const [total, setTotal] = useState(0);
  const [offset, setOffset] = useState(0);
  const [recordSearch, setRecordSearch] = useState("");
  const [loading, setLoading] = useState(false);
  const [recordsError, setRecordsError] = useState("");
  const [selectedRecord, setSelectedRecord] = useState<DatasetRecord | null>(null);
  const [files, setFiles] = useState<DatasetFile[]>([]);
  const [signal, setSignal] = useState<SignalData | null>(null);
  const [previewLoading, setPreviewLoading] = useState(false);
  const [previewError, setPreviewError] = useState("");
  const [mediaError, setMediaError] = useState("");

  const activeDataset = data.datasets.find((d) => d.id === selected);
  const imageFile = files.find((file) => /\.(png|jpe?g|webp)$/i.test(file.uri));
  const audioFile = files.find((file) => /\.(wav|mp3|flac|ogg)$/i.test(file.uri));
  const textFile = files.find((file) => /\.(csv|txt|hea|json)$/i.test(file.uri));
  const fileUrl = (uri: string) =>
    apiUrl(`/api/preview/file?dataset=${encodeURIComponent(selected)}&uri=${encodeURIComponent(uri)}`);
  const filteredDatasets = data.datasets.filter((d) =>
    `${d.name} ${d.id} ${d.modality}`.toLowerCase().includes(query.toLowerCase()),
  );

  useEffect(() => {
    if (view !== "records" || !selected) return;
    const controller = new AbortController();
    setLoading(true);
    setRecordsError("");
    setRecords([]);
    setTotal(0);
    const params = new URLSearchParams({ limit: "50", offset: String(offset), q: recordSearch });
    void fetch(apiUrl(`/api/datasets/${encodeURIComponent(selected)}/records?${params}`), {
      signal: controller.signal,
    })
      .then(async (r) => {
        const j = await r.json();
        if (!r.ok) throw new Error(j.error || "Failed to load records");
        setRecords(j.records || []);
        setTotal(Number(j.total) || 0);
      })
      .catch((error: unknown) => {
        if (!controller.signal.aborted) setRecordsError(error instanceof Error ? error.message : "Could not load records from the API.");
      })
      .finally(() => {
        if (!controller.signal.aborted) setLoading(false);
      });
    return () => controller.abort();
  }, [view, selected, offset, recordSearch]);

  useEffect(() => {
    if (!selectedRecord || !selected) return;
    const controller = new AbortController();
    setPreviewLoading(true);
    setPreviewError("");
    setFiles([]);
    setSignal(null);
    setMediaError("");
    void fetch(
      apiUrl(`/api/datasets/${encodeURIComponent(selected)}/records/${encodeURIComponent(selectedRecord.id)}/files`),
      { signal: controller.signal },
    )
      .then(async (r) => {
        const j = await r.json();
        if (!r.ok) throw new Error(j.error || "Could not load record files from the API.");
        setFiles(j.files || []);
        if (activeDataset?.modality === "ppg") {
          try {
            const sr = await fetch(
              apiUrl(`/api/preview/signal?dataset=${encodeURIComponent(selected)}&record=${encodeURIComponent(selectedRecord.id)}`),
              { signal: controller.signal },
            );
            const body = await sr.json();
            if (!sr.ok) throw new Error(body.error || "Signal preview is unavailable.");
            setSignal(body);
          } catch (error) {
            if (!controller.signal.aborted) setPreviewError(error instanceof Error ? error.message : "Signal preview is unavailable.");
          }
        }
      })
      .catch((error: unknown) => {
        if (controller.signal.aborted) return;
        setFiles([]);
        setSignal(null);
        setPreviewError(error instanceof Error ? error.message : "Could not load record files from the API.");
      })
      .finally(() => {
        if (!controller.signal.aborted) setPreviewLoading(false);
      });
    return () => controller.abort();
  }, [selectedRecord, selected, activeDataset?.modality]);

  if (view === "datasets") {
    return (
      <section className="rounded-lg border border-border bg-card">
        <div className="flex items-center justify-between border-b border-border px-4 py-3">
          <div>
            <h2 className="text-sm font-semibold text-foreground">
              Bronze dataset catalog <span className="ml-1 font-mono text-muted-foreground">({filteredDatasets.length})</span>
            </h2>
            <p className="text-xs text-muted-foreground">
              Select a modality collection to inspect raw immutable records and previews.
            </p>
          </div>
        </div>
        <div className="grid gap-3 p-4 sm:grid-cols-2 lg:grid-cols-3">
          {filteredDatasets.map((d) => (
            <button
              key={d.id}
              type="button"
              onClick={() => {
                setSelected(d.id);
                setView("records");
                setOffset(0);
                setSelectedRecord(null);
              }}
              className="group flex flex-col justify-between rounded-lg border border-border bg-background p-4 text-left transition-colors hover:border-primary/50 hover:bg-accent/40"
            >
              <div className="flex items-start justify-between gap-3">
                <span className="flex size-9 items-center justify-center rounded-md border border-border bg-card text-primary">
                  <ModalityIcon modality={d.modality} className="size-4" />
                </span>
                <span className="rounded-md bg-muted px-2 py-0.5 font-mono text-[10px] font-semibold uppercase text-muted-foreground">
                  {d.modality}
                </span>
              </div>
              <div className="mt-3">
                <div className="font-semibold text-foreground">{d.name}</div>
                <div className="mt-0.5 font-mono text-xs text-muted-foreground">
                  {d.id} · {d.version ?? "source"}
                </div>
              </div>
              <div className="mt-4 flex items-center justify-between border-t border-border pt-3 text-xs text-muted-foreground">
                <span className="tabular-nums font-mono">{fmt(d.records)} records</span>
                <span className="tabular-nums font-mono">{formatBytes(d.bytes)}</span>
              </div>
            </button>
          ))}
        </div>
      </section>
    );
  }

  return (
    <div className="space-y-4">
      <section className="overflow-hidden rounded-lg border border-border bg-card">
        <div className="flex flex-wrap items-center justify-between gap-3 border-b border-border px-4 py-3">
          <div className="flex items-center gap-3">
            <button
              type="button"
              onClick={() => {
                setView("datasets");
                setSelectedRecord(null);
              }}
              className="inline-flex items-center gap-1 rounded-md border border-border bg-background px-2.5 py-1.5 text-xs font-medium hover:bg-muted"
            >
              <ChevronLeft className="size-3.5" />
              Datasets
            </button>
            <div>
              <h2 className="text-sm font-semibold text-foreground">
                {activeDataset?.name ?? selected}{" "}
                <span className="ml-1 font-mono text-xs text-muted-foreground">({fmt(total)} records)</span>
              </h2>
              <p className="text-xs text-muted-foreground">Click any record to inspect files and waveform preview.</p>
            </div>
          </div>
          <label className="relative flex items-center">
            <Search className="pointer-events-none absolute left-2.5 size-3.5 text-muted-foreground" />
            <input
              value={recordSearch}
              onChange={(e) => {
                setRecordSearch(e.target.value);
                setOffset(0);
              }}
              placeholder="Filter record or subject…"
              className="rounded-md border border-input bg-background py-1.5 pl-8 pr-3 text-xs text-foreground outline-none focus:ring-2 focus:ring-ring"
            />
          </label>
        </div>

        <div className="divide-y divide-border">
          {loading ? (
            <div className="flex items-center justify-center gap-2 py-12 text-sm text-muted-foreground">
              <Loader2 className="size-4 animate-spin" />
              Loading records…
            </div>
          ) : (
            records.map((rec) => (
              <button
                key={rec.id}
                type="button"
                onClick={() => setSelectedRecord(rec)}
                className="flex w-full items-center justify-between gap-3 px-4 py-3 text-left transition-colors hover:bg-muted/40"
              >
                <div className="flex items-center gap-3">
                  <ModalityIcon modality={activeDataset?.modality ?? ""} className="size-4 text-muted-foreground" />
                  <div>
                    <div className="font-mono text-xs font-semibold text-foreground">{rec.id}</div>
                    <div className="text-xs text-muted-foreground">
                      {rec.subject ? `Subject ${rec.subject} · ` : ""}
                      {rec.format}
                      {rec.sampling_rate ? ` · ${fmt(rec.sampling_rate)} Hz` : ""}
                    </div>
                  </div>
                </div>
                <div className="flex items-center gap-3">
                  <span className="font-mono text-xs text-muted-foreground">{rec.file_count} files</span>
                  <ChevronRight className="size-4 text-muted-foreground" />
                </div>
              </button>
            ))
          )}
        </div>
        {recordsError && <div role="alert" className="border-t border-status-failed/20 bg-status-failed/5 px-4 py-3 text-xs text-status-failed">{recordsError}</div>}
        {!loading && !recordsError && records.length === 0 && (
          <div className="px-4 py-12 text-center text-sm text-muted-foreground">No records were returned by the API.</div>
        )}
      </section>

      {selectedRecord && (
        <div
          className="fixed inset-0 z-50 flex items-center justify-center bg-foreground/30 p-4 backdrop-blur-[2px]"
          onMouseDown={(e) => {
            if (e.target === e.currentTarget) setSelectedRecord(null);
          }}
        >
          <section className="flex max-h-[88vh] w-full max-w-4xl flex-col overflow-hidden rounded-xl border border-border bg-card shadow-2xl">
            <header className="flex items-center justify-between border-b border-border px-4 py-3">
              <div>
                <div className="font-mono text-sm font-semibold text-foreground">{selectedRecord.id}</div>
                <div className="text-xs text-muted-foreground">
                  {activeDataset?.name} · {selectedRecord.format} · {files.length} source files
                </div>
              </div>
              <button
                type="button"
                onClick={() => setSelectedRecord(null)}
                aria-label="Close preview"
                className="rounded-md p-1.5 text-muted-foreground hover:bg-muted hover:text-foreground"
              >
                <X className="size-4" />
              </button>
            </header>
            <div className="flex flex-wrap gap-2 border-b border-border bg-muted/30 px-4 py-2.5">
              {files.map((f) => (
                <span
                  key={f.uri}
                  className="inline-flex items-center gap-1.5 rounded-md border border-border bg-card px-2.5 py-1 font-mono text-xs text-foreground"
                >
                  <FileText className="size-3 text-muted-foreground" />
                  {f.role}
                  <span className="text-muted-foreground">({formatBytes(f.bytes)})</span>
                </span>
              ))}
            </div>
            <div className="flex-1 overflow-y-auto p-4">
              {previewLoading ? (
                <div className="flex items-center justify-center gap-2 py-12 text-sm text-muted-foreground">
                  <Loader2 className="size-4 animate-spin" />
                  Loading preview…
                </div>
              ) : signal ? (
                <SignalChart signal={signal} />
              ) : imageFile ? (
                <div className="space-y-3">
                  <div className="flex items-center justify-between rounded-md border border-border bg-background px-3 py-2 text-xs">
                    <span className="font-semibold">Image preview · {selectedRecord.width ?? "—"} × {selectedRecord.height ?? "—"}</span>
                    <div className="flex items-center gap-3">
                      {selectedRecord.ohif_study_uid && (
                        <a
                          href={ohifUrl(selectedRecord.ohif_study_uid)}
                          target="_blank"
                          rel="noreferrer"
                          className="inline-flex items-center gap-1 text-primary hover:underline"
                        >
                          Open in OHIF <ExternalLink className="size-3" />
                        </a>
                      )}
                      <a href={fileUrl(imageFile.uri)} target="_blank" rel="noreferrer" className="inline-flex items-center gap-1 text-primary hover:underline">
                        Open image <ExternalLink className="size-3" />
                      </a>
                    </div>
                  </div>
                  {selectedRecord.ohif_study_uid ? (
                    <iframe
                      className="h-[72vh] w-full rounded-md border border-border bg-black"
                      title={`OHIF viewer for ${selectedRecord.id}`}
                      src={ohifUrl(selectedRecord.ohif_study_uid)}
                      allow="fullscreen"
                    />
                  ) : (
                    <div className="flex h-[72vh] items-center justify-center overflow-auto rounded-md border border-border bg-muted/30 p-4">
                      {mediaError ? (
                        <div role="alert" className="text-sm text-status-failed">{mediaError}</div>
                      ) : (
                        <img
                          className="max-h-full max-w-full object-contain"
                          src={fileUrl(imageFile.uri)}
                          alt={`Medical image ${selectedRecord.id}`}
                          onError={() => setMediaError(`Missing data for ${imageFile.uri} in the GCS bucket and local storage.`)}
                        />
                      )}
                    </div>
                  )}
                </div>
              ) : audioFile ? (
                <div className="flex h-full flex-col items-center justify-center gap-5 rounded-md border border-border bg-muted/20 p-8">
                  <div className="text-center">
                    <div className="font-mono text-lg font-semibold text-foreground">{selectedRecord.id}</div>
                    <div className="mt-1 text-sm text-muted-foreground">{audioFile.role} · {formatBytes(audioFile.bytes)}</div>
                  </div>
                  {mediaError ? (
                    <div role="alert" className="text-sm text-status-failed">{mediaError}</div>
                  ) : (
                    <audio
                      className="w-full max-w-3xl"
                      controls
                      preload="metadata"
                      src={fileUrl(audioFile.uri)}
                      onError={() => setMediaError(`Missing data for ${audioFile.uri} in the GCS bucket and local storage.`)}
                    >
                      Audio playback is not supported by this browser.
                    </audio>
                  )}
                </div>
              ) : textFile ? (
                <iframe className="h-[72vh] w-full rounded-md border border-border bg-background" title={`${selectedRecord.id} ${textFile.role}`} src={fileUrl(textFile.uri)} />
              ) : (
                <div className="rounded-lg border border-dashed border-border p-10 text-center text-sm text-muted-foreground">
                  {previewError || "No supported preview file was returned by the API for this record."}
                </div>
              )}
            </div>
          </section>
        </div>
      )}
    </div>
  );
}
