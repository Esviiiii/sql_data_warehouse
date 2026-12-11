"use client";

import { useCallback, useEffect, useId, useRef, useState } from "react";
import {
  ALLOWED_EXTENSIONS,
  CONTENT_TYPES,
  FILE_TYPE_LABEL,
  MAX_FILE_BYTES,
  MAX_UPLOAD_STATUS_IDS,
  getExtension,
  isAllowedExtension,
  validateFile,
  type AllowedExtension,
} from "@/lib/upload-config";
import type { Stage, StageState, UploadProgress } from "@/lib/pipeline-progress";

type Status = "uploading" | "ready" | "submitted" | "failed" | "rejected";

interface UploadItem {
  id: string;
  file: File;
  status: Status;
  loaded: number;
  startedAt: number;
  error?: string;
  /** Browser → Storage transfer time */
  uploadMs?: number;
  path?: string;
  /** file_uploads.id once the server queued the upload for the ETL */
  uploadId?: string;
  progress?: UploadProgress;
}

const POLL_MS = 3000;
/** Stop watching after this long; the daily cron may pick a file up much later. */
const POLL_FOR_MS = 15 * 60 * 1000;

const TYPE_STYLES: Record<AllowedExtension | "other", { badge: string; bar: string }> = {
  csv: { badge: "bg-csv/10 text-csv", bar: "bg-csv" },
  json: { badge: "bg-json/10 text-json", bar: "bg-json" },
  txt: { badge: "bg-txt/10 text-txt", bar: "bg-txt" },
  xlsx: { badge: "bg-csv/10 text-csv", bar: "bg-csv" },
  other: { badge: "bg-muted/10 text-muted", bar: "bg-muted" },
};

function formatBytes(n: number) {
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KB`;
  return `${(n / 1024 / 1024).toFixed(1)} MB`;
}

function timeLeft(item: UploadItem) {
  const elapsed = (Date.now() - item.startedAt) / 1000;
  if (elapsed < 0.4 || item.loaded === 0) return "Starting…";
  const rate = item.loaded / elapsed;
  const secs = Math.max(1, Math.round((item.file.size - item.loaded) / rate));
  return secs < 60 ? `${secs}s left` : `${Math.ceil(secs / 60)} min left`;
}

/** Ask for a signed upload URL and transfer the file directly to Storage. */
function uploadFile(
  file: File,
  onProgress: (loaded: number) => void,
  signal: AbortSignal,
): Promise<string> {
  return (async () => {
    const signRes = await fetch("/api/uploads", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ fileName: file.name, size: file.size }),
      signal,
    });
    const sign = await signRes.json().catch(() => ({}));
    if (!signRes.ok) throw new Error(sign.error ?? "The server couldn't prepare this upload.");

    const ext = getExtension(file.name);
    const body = new FormData();
    body.append("cacheControl", "3600");
    body.append("", new Blob([file], { type: isAllowedExtension(ext) ? CONTENT_TYPES[ext] : file.type }), file.name);

    await new Promise<void>((resolve, reject) => {
      const xhr = new XMLHttpRequest();
      xhr.open("PUT", sign.signedUrl);
      xhr.setRequestHeader("x-upsert", "false");
      const key = process.env.NEXT_PUBLIC_SUPABASE_PUBLISHABLE_KEY;
      if (key) xhr.setRequestHeader("apikey", key);
      xhr.upload.onprogress = (e) => e.lengthComputable && onProgress(Math.min(file.size, (e.loaded / e.total) * file.size));
      xhr.onload = () => {
        if (xhr.status < 300) return resolve();
        let message = `Storage rejected the file (HTTP ${xhr.status}).`;
        try {
          message = JSON.parse(xhr.responseText).message ?? message;
        } catch {}
        reject(new Error(message));
      };
      xhr.onerror = () => reject(new Error("Connection lost during upload. Check your network and retry."));
      xhr.onabort = () => reject(new DOMException("Aborted", "AbortError"));
      signal.addEventListener("abort", () => xhr.abort(), { once: true });
      xhr.send(body);
    });

    return sign.path as string;
  })();
}

export default function Dropzone() {
  const [items, setItems] = useState<UploadItem[]>([]);
  const [dragging, setDragging] = useState(false);
  const [announcement, setAnnouncement] = useState("");
  const [submitting, setSubmitting] = useState(false);
  const [submissionError, setSubmissionError] = useState("");
  const inputRef = useRef<HTMLInputElement>(null);
  const controllers = useRef(new Map<string, AbortController>());
  const dragDepth = useRef(0);
  const hintId = useId();
  const [, tick] = useState(0);

  const patch = useCallback((id: string, p: Partial<UploadItem>) => {
    setItems((prev) => prev.map((it) => (it.id === id ? { ...it, ...p } : it)));
  }, []);

  const start = useCallback(
    (id: string, file: File) => {
      const controller = new AbortController();
      controllers.current.set(id, controller);
      const startedAt = Date.now();
      patch(id, { status: "uploading", loaded: 0, startedAt, error: undefined });
      uploadFile(file, (loaded) => patch(id, { loaded }), controller.signal)
        .then((path) => {
          patch(id, { status: "ready", loaded: file.size, path, uploadMs: Date.now() - startedAt });
          setAnnouncement(`${file.name} ready to ingest.`);
        })
        .catch((err: unknown) => {
          if (err instanceof DOMException && err.name === "AbortError") return;
          const error = err instanceof Error ? err.message : "Upload failed.";
          patch(id, { status: "failed", error });
          setAnnouncement(`${file.name} failed: ${error}`);
        })
        .finally(() => controllers.current.delete(id));
    },
    [patch],
  );

  const addFiles = useCallback(
    (list: FileList | File[]) => {
      const added = Array.from(list).map<UploadItem>((file) => {
        const problem = validateFile(file.name, file.size);
        return {
          id: crypto.randomUUID(),
          file,
          status: problem ? "rejected" : "uploading",
          loaded: 0,
          startedAt: Date.now(),
          error: problem ?? undefined,
        };
      });
      setItems((prev) => [...added, ...prev]);
      const rejected = added.filter((i) => i.status === "rejected");
      if (rejected.length) setAnnouncement(`${rejected.map((r) => r.file.name).join(", ")} rejected.`);
      added.filter((i) => i.status === "uploading").forEach((i) => start(i.id, i.file));
    },
    [start],
  );

  const remove = (id: string) => {
    controllers.current.get(id)?.abort();
    setItems((prev) => prev.filter((i) => i.id !== id));
  };

  const uploading = items.some((i) => i.status === "uploading");
  const ready = items.flatMap((item) => item.status === "ready" && item.path
    ? [{ path: item.path, originalName: item.file.name }]
    : []);

  async function submit() {
    if (uploading || submitting || ready.length === 0) return;
    setSubmitting(true);
    setSubmissionError("");
    try {
      const response = await fetch("/api/uploads/complete", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ files: ready }),
      });
      const result = await response.json();
      if (!response.ok) throw new Error(result.error ?? "Could not queue files for ingestion.");
      const uploads = result.uploads as { path: string; id: string }[];
      const ids = new Map(uploads.map(({ path, id }) => [path, id]));
      setItems((prev) => prev.map((item) => {
        const uploadId = item.path ? ids.get(item.path) : undefined;
        return uploadId ? { ...item, status: "submitted", uploadId } : item;
      }));
      setAnnouncement(`${uploads.length} ${uploads.length === 1 ? "file" : "files"} queued for ingestion.`);
    } catch (err) {
      setSubmissionError(err instanceof Error ? err.message : "Could not queue files for ingestion. Try again.");
    } finally {
      setSubmitting(false);
    }
  }

  useEffect(() => {
    if (!uploading) return;
    const t = setInterval(() => tick((n) => n + 1), 1000);
    return () => clearInterval(t);
  }, [uploading]);

  // Follow each registered upload through bronze, silver and gold until it settles.
  const pollIds = items
    .filter((i) => i.status === "submitted" && i.uploadId && !i.progress?.settled)
    .map((i) => i.uploadId)
    .join(",");
  useEffect(() => {
    if (!pollIds) return;
    let cancelled = false;
    const since = Date.now();
    const ids = pollIds.split(",");
    const groups: string[] = [];
    for (let start = 0; start < ids.length; start += MAX_UPLOAD_STATUS_IDS) {
      groups.push(ids.slice(start, start + MAX_UPLOAD_STATUS_IDS).join(","));
    }
    const poll = async () => {
      if (Date.now() - since > POLL_FOR_MS) return clearInterval(t);
      const results = await Promise.allSettled(groups.map(async (group) => {
        const res = await fetch(`/api/uploads/status?ids=${group}`, { cache: "no-store" });
        if (!res.ok) return [];
        const { uploads } = (await res.json()) as { uploads: UploadProgress[] };
        return uploads;
      }));
      if (cancelled) return;
      const uploads = results.flatMap((result) => result.status === "fulfilled" ? result.value : []);
      if (!uploads.length) return;
      const byId = new Map(uploads.map((u) => [u.id, u]));
      setItems((prev) =>
        prev.map((it) => {
          const row = it.uploadId ? byId.get(it.uploadId) : undefined;
          return row ? { ...it, progress: row } : it;
        }),
      );
    };
    const t = setInterval(poll, POLL_MS);
    void poll();
    return () => {
      cancelled = true;
      clearInterval(t);
    };
  }, [pollIds]);

  useEffect(() => {
    const map = controllers.current;
    return () => map.forEach((c) => c.abort());
  }, []);

  const doneCount = items.filter((i) => i.status === "ready" || i.status === "submitted").length;

  return (
    <div className="w-full">
      <button
        type="button"
        aria-describedby={hintId}
        onClick={() => inputRef.current?.click()}
        onDragEnter={(e) => {
          e.preventDefault();
          dragDepth.current += 1;
          setDragging(true);
        }}
        onDragOver={(e) => e.preventDefault()}
        onDragLeave={() => {
          dragDepth.current -= 1;
          if (dragDepth.current <= 0) setDragging(false);
        }}
        onDrop={(e) => {
          e.preventDefault();
          dragDepth.current = 0;
          setDragging(false);
          if (e.dataTransfer.files.length) addFiles(e.dataTransfer.files);
        }}
        data-dragging={dragging || undefined}
        className="group relative flex w-full flex-col items-center rounded-[20px] border-[1.5px] border-dashed border-[#62676a] bg-wash px-6 pt-16 pb-14 text-center sm:pt-20 sm:pb-16 outline-none transition-[border-color,background-color,box-shadow] duration-200 hover:border-[#7d8386] focus-visible:border-signal focus-visible:ring-4 focus-visible:ring-signal/15 data-[dragging]:border-solid data-[dragging]:border-signal data-[dragging]:bg-signal/10 data-[dragging]:shadow-[0_0_0_6px_rgba(106,159,245,0.12)]"
      >
        <DocumentFan />
        <span className="mt-7 text-[17px] font-semibold tracking-[-0.01em] text-ink">
          {dragging ? "Release to upload" : "Drop files here"}
        </span>
        <span id={hintId} className="mt-1.5 text-sm text-muted">
          {FILE_TYPE_LABEL} · Up to {MAX_FILE_BYTES / 1024 / 1024} MB per file
          <br />
          For XLSX, put column names in the first worksheet’s first row.
        </span>
        <span className="mt-5 inline-flex items-center rounded-full border border-line bg-surface px-4 py-1.5 text-sm font-medium text-ink shadow-[0_1px_0_rgba(0,0,0,0.2)] transition-colors group-hover:border-[#6a6f72]">
          Browse files
        </span>
      </button>
      <input
        ref={inputRef}
        type="file"
        multiple
        tabIndex={-1}
        accept={ALLOWED_EXTENSIONS.map((ext) => `.${ext}`).join(",")}
        className="sr-only"
        onChange={(e) => {
          if (e.target.files?.length) addFiles(e.target.files);
          e.target.value = "";
        }}
      />

      <p aria-live="polite" className="sr-only">
        {announcement}
      </p>

      {items.length > 0 && (
        <div className="mt-5">
          <div className="mb-2 flex items-baseline justify-between px-1 text-sm">
            <span className="font-medium text-ink">
              {doneCount} of {items.length} uploaded
            </span>
            {!uploading && !submitting && (
              <button
                type="button"
                onClick={() => {
                  setItems([]);
                  setSubmissionError("");
                }}
                className="rounded text-muted underline-offset-4 hover:text-ink hover:underline focus-visible:outline-2 focus-visible:outline-signal"
              >
                Clear list
              </button>
            )}
          </div>
          <ul className="divide-y divide-line overflow-hidden rounded-2xl border border-line bg-surface">
            {items.map((item) => (
              <FileRow
                key={item.id}
                item={item}
                onRetry={() => start(item.id, item.file)}
                onRemove={() => remove(item.id)}
                submitting={submitting}
              />
            ))}
          </ul>
          <div className="mt-4 flex flex-wrap items-center justify-end gap-3">
            {ready.length > 0 && (
              <span className="text-sm text-muted">
                {ready.length} {ready.length === 1 ? "file" : "files"} ready to ingest
              </span>
            )}
            <button
              type="button"
              onClick={submit}
              disabled={uploading || submitting || ready.length === 0}
              className="rounded-full bg-ink px-5 py-2 text-sm font-semibold text-background hover:opacity-90 focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-signal disabled:opacity-40"
            >
              {submitting ? "Queuing…" : "Ingest"}
            </button>
          </div>
          {submissionError && <p role="alert" className="mt-2 text-right text-sm text-danger">{submissionError}</p>}
        </div>
      )}
    </div>
  );
}

function FileRow({ item, onRetry, onRemove, submitting }: {
  item: UploadItem;
  onRetry: () => void;
  onRemove: () => void;
  submitting: boolean;
}) {
  const ext = getExtension(item.file.name);
  const style = TYPE_STYLES[isAllowedExtension(ext) ? ext : "other"];
  const pct = Math.round((item.loaded / item.file.size) * 100) || 0;
  const bad = item.status === "failed" || item.status === "rejected";

  return (
    <li className="flex gap-3.5 px-4 py-3.5">
      <span
        className={`flex h-10 w-10 shrink-0 items-center justify-center rounded-[10px] text-[11px] font-bold uppercase tracking-wide ${style.badge}`}
      >
        {(ext || "?").slice(0, 4)}
      </span>
      <div className="min-w-0 flex-1">
        <div className="flex items-start gap-2">
          <p className="min-w-0 flex-1 truncate text-sm font-medium text-ink" title={item.file.name}>
            {item.file.name}
          </p>
          {item.status === "failed" && (
            <button
              type="button"
              onClick={onRetry}
              aria-label={`Retry ${item.file.name}`}
              className="shrink-0 rounded-md px-2 py-0.5 text-xs font-semibold text-signal hover:bg-signal/10 focus-visible:outline-2 focus-visible:outline-signal"
            >
              Retry
            </button>
          )}
          <button
            type="button"
            onClick={onRemove}
            disabled={submitting && item.status === "ready"}
            aria-label={`${item.status === "uploading" ? "Cancel" : "Remove"} ${item.file.name}`}
            className="-mr-1 flex h-6 w-6 shrink-0 items-center justify-center rounded-md text-muted hover:bg-wash hover:text-ink focus-visible:outline-2 focus-visible:outline-signal disabled:opacity-40"
          >
            <svg aria-hidden viewBox="0 0 16 16" className="h-3.5 w-3.5" fill="none" stroke="currentColor" strokeWidth={1.8} strokeLinecap="round">
              <path d="M4 4l8 8M12 4l-8 8" />
            </svg>
          </button>
        </div>

        <p className={`mt-0.5 text-xs ${bad ? "text-danger" : "text-muted"}`}>
          {item.status === "uploading" && `${formatBytes(item.loaded)} of ${formatBytes(item.file.size)} · ${timeLeft(item)}`}
          {(item.status === "ready" || item.status === "submitted") && (
            <span className="inline-flex items-center gap-1">
              {formatBytes(item.file.size)}
              <span aria-hidden>·</span>
              <svg aria-hidden viewBox="0 0 16 16" className="h-3.5 w-3.5 text-csv" fill="none" stroke="currentColor" strokeWidth={2} strokeLinecap="round" strokeLinejoin="round">
                <path d="M3.5 8.5l3 3 6-7" />
              </svg>
              <span className="text-csv">{item.status === "ready" ? "Uploaded · Ready to ingest" : "Sent for ingestion"}</span>
            </span>
          )}
          {bad && item.error}
        </p>
        {item.status === "submitted" && <PipelineProgress progress={item.progress} uploadMs={item.uploadMs} />}

        {(item.status === "uploading" || item.status === "failed") && (
          <div
            role="progressbar"
            aria-label={`${item.file.name} upload progress`}
            aria-valuemin={0}
            aria-valuemax={100}
            aria-valuenow={pct}
            className="mt-2 h-1.5 overflow-hidden rounded-full bg-line"
          >
            <div
              className={`h-full rounded-full transition-[width] duration-300 ease-out ${item.status === "failed" ? "bg-danger" : style.bar}`}
              style={{ width: `${Math.max(pct, 3)}%` }}
            />
          </div>
        )}
      </div>
    </li>
  );
}

const TONE = { muted: "text-muted", ok: "text-csv", bad: "text-danger" } as const;

const DOT: Record<StageState, string> = {
  done: "bg-csv",
  active: "bg-signal animate-pulse",
  failed: "bg-danger",
  pending: "border border-muted",
  skipped: "bg-line",
  unavailable: "bg-line",
};

const STATE_WORDS: Record<StageState, string> = {
  done: "done",
  active: "in progress",
  failed: "failed",
  pending: "waiting",
  skipped: "skipped",
  unavailable: "not available",
};

function formatTime(iso?: string) {
  return iso ? new Date(iso).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" }) : "";
}

function formatDuration(ms: number) {
  if (ms < 1000) return `${Math.max(0, Math.round(ms))} ms`;
  if (ms < 60_000) return `${(ms / 1000).toFixed(1)} s`;
  const m = Math.floor(ms / 60_000);
  return `${m} min ${Math.round((ms % 60_000) / 1000)} s`;
}

function stageDuration(stage: Stage) {
  if (!stage.startedAt || !stage.finishedAt) return undefined;
  return formatDuration(Date.parse(stage.finishedAt) - Date.parse(stage.startedAt));
}

/** Upload registered → last stage finished, once nothing is left running */
function totalTime(progress: UploadProgress) {
  if (!progress.settled) return undefined;
  const start = progress.stages[0]?.finishedAt;
  const ends = progress.stages.flatMap((s) => (s.finishedAt ? [Date.parse(s.finishedAt)] : []));
  if (!start || ends.length < 2) return undefined;
  return formatDuration(Math.max(...ends) - Date.parse(start));
}

/** Summary line plus a timeline: Uploaded → Staging → Bronze → Silver → Gold. */
function PipelineProgress({ progress, uploadMs }: { progress?: UploadProgress; uploadMs?: number }) {
  const summary = progress?.summary ?? { text: "Waiting to load…", tone: "muted" as const };
  const total = progress && totalTime(progress);
  return (
    <>
      <p className={`mt-0.5 text-xs ${TONE[summary.tone]}`} title={summary.text}>
        {summary.text}
      </p>
      {progress && (
        <details open className="mt-2">
          <summary className="w-fit cursor-pointer select-none rounded text-xs text-muted hover:text-ink focus-visible:outline-2 focus-visible:outline-signal">
            Progress log{total ? ` · ${total} from upload to finish` : ""}
          </summary>
          <ol className="mt-2.5">
            {progress.stages.map((stage, i) => (
              <StageRow
                key={stage.key}
                stage={stage.key === "upload" && uploadMs != null ? { ...stage, detail: `Sent to storage in ${formatDuration(uploadMs)}` } : stage}
                last={i === progress.stages.length - 1}
              />
            ))}
          </ol>
        </details>
      )}
    </>
  );
}

function StageRow({ stage, last }: { stage: Stage; last: boolean }) {
  const duration = stageDuration(stage);
  const time = formatTime(stage.finishedAt ?? stage.startedAt);
  const dim = stage.state === "pending" || stage.state === "skipped" || stage.state === "unavailable";
  return (
    <li className={`relative flex gap-2.5 ${last ? "" : "pb-3"}`}>
      {!last && <span aria-hidden className="absolute top-3.5 bottom-0 left-[4.5px] w-px bg-line" />}
      <span aria-hidden className={`mt-[3px] h-2.5 w-2.5 shrink-0 rounded-full ${DOT[stage.state]}`} />
      <div className="min-w-0 flex-1">
        <div className="flex items-baseline gap-2 text-xs">
          <span className={`font-medium ${stage.state === "failed" ? "text-danger" : dim ? "text-muted" : "text-ink"}`}>
            {stage.label}
            <span className="sr-only"> ({STATE_WORDS[stage.state]})</span>
          </span>
          <span className="ml-auto shrink-0 tabular-nums text-muted">
            {stage.state === "active" ? (stage.startedAt ? `started ${formatTime(stage.startedAt)} · running…` : "running…") : time}
            {duration && ` · ${duration}`}
          </span>
        </div>
        {stage.detail && (
          <p className={`mt-0.5 break-words text-[11px] ${stage.state === "failed" ? "text-danger" : "text-muted"}`}>{stage.detail}</p>
        )}
        {stage.substeps && stage.substeps.length > 0 && (
          <ul className="mt-1.5 space-y-1 border-l border-line pl-3">
            {stage.substeps.map((sub) => {
              const subDuration = stageDuration(sub);
              return (
                <li key={sub.key} className="text-[11px]">
                  <div className="flex items-baseline gap-2">
                    <span aria-hidden className={`h-1.5 w-1.5 shrink-0 translate-y-[-1px] rounded-full ${DOT[sub.state]}`} />
                    <span className={sub.state === "failed" ? "text-danger" : sub.state === "done" || sub.state === "active" ? "text-ink" : "text-muted"}>
                      {sub.label}
                      <span className="sr-only"> ({STATE_WORDS[sub.state]})</span>
                    </span>
                    <span className="ml-auto shrink-0 tabular-nums text-muted">
                      {sub.state === "active" ? "running…" : formatTime(sub.finishedAt)}
                      {subDuration && ` · ${subDuration}`}
                    </span>
                  </div>
                  {sub.detail && (
                    <p className={`ml-3.5 break-words ${sub.state === "failed" ? "text-danger" : "text-muted"}`}>{sub.detail}</p>
                  )}
                </li>
              );
            })}
          </ul>
        )}
      </div>
    </li>
  );
}

/** Three stacked documents that fan open on hover and lift when files are dragged over. */
function DocumentFan() {
  const docs = [
    { label: "CSV", color: "bg-csv", rest: "-rotate-[11deg] -translate-x-8", hover: "group-hover:-rotate-[15deg] group-hover:-translate-x-11", drag: "group-data-[dragging]:-rotate-[20deg] group-data-[dragging]:-translate-x-14 group-data-[dragging]:-translate-y-2" },
    { label: "TXT", color: "bg-txt", rest: "rotate-[11deg] translate-x-8", hover: "group-hover:rotate-[15deg] group-hover:translate-x-11", drag: "group-data-[dragging]:rotate-[20deg] group-data-[dragging]:translate-x-14 group-data-[dragging]:-translate-y-2" },
    { label: "JSON", color: "bg-json", rest: "", hover: "group-hover:-translate-y-1", drag: "group-data-[dragging]:-translate-y-4" },
  ];
  return (
    <span aria-hidden className="relative block h-[92px] w-[72px]">
      {docs.map((d) => (
        <span
          key={d.label}
          className={`absolute inset-0 origin-bottom rounded-[10px] border border-line bg-raised shadow-[0_8px_18px_-6px_rgba(0,0,0,0.45)] transition-transform duration-300 ease-[cubic-bezier(.2,.8,.2,1)] ${d.rest} ${d.hover} ${d.drag}`}
        >
          <span className="absolute top-0 right-0 h-4 w-4 rounded-bl-[6px] rounded-tr-[10px] border-b border-l border-line bg-surface" />
          <span className="absolute top-5 left-2.5 right-5 flex flex-col gap-1.5">
            <span className="h-[3px] rounded-full bg-line" />
            <span className="h-[3px] w-3/4 rounded-full bg-line" />
            <span className="h-[3px] w-5/6 rounded-full bg-line" />
          </span>
          <span className={`absolute bottom-2.5 left-2.5 rounded-[4px] px-1.5 py-[1px] text-[9px] font-bold tracking-wide text-[#1e2021] ${d.color}`}>
            {d.label}
          </span>
        </span>
      ))}
    </span>
  );
}
