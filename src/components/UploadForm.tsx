"use client";

import { useCallback, useRef, useState } from "react";
import { getSupabaseBrowser } from "@/lib/supabase-browser";
import { CONTENT_TYPES, MAX_FILE_BYTES, getExtension, isAllowedExtension, validateFile } from "@/lib/upload-config";

type Status = "queued" | "uploading" | "done" | "error";

interface Item {
  id: string;
  file: File;
  status: Status;
  message?: string;
}

function formatBytes(n: number) {
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KB`;
  return `${(n / 1024 / 1024).toFixed(1)} MB`;
}

async function uploadOne(file: File): Promise<string> {
  const signRes = await fetch("/api/uploads", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ fileName: file.name, size: file.size }),
  });
  const sign = await signRes.json();
  if (!signRes.ok) throw new Error(sign.error ?? "Could not prepare upload.");

  const ext = getExtension(file.name);
  const contentType = isAllowedExtension(ext) ? CONTENT_TYPES[ext] : file.type;
  const { error } = await getSupabaseBrowser()
    .storage.from(sign.bucket)
    .uploadToSignedUrl(sign.path, sign.token, file, { contentType });
  if (error) throw new Error(error.message);

  const doneRes = await fetch("/api/uploads/complete", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ path: sign.path, originalName: file.name }),
  });
  const done = await doneRes.json();
  if (!doneRes.ok) throw new Error(done.error ?? "Could not finalize upload.");
  return done.recorded ? "Uploaded and queued for ETL" : "Uploaded to storage";
}

export default function UploadForm() {
  const [items, setItems] = useState<Item[]>([]);
  const [dragging, setDragging] = useState(false);
  const [busy, setBusy] = useState(false);
  const inputRef = useRef<HTMLInputElement>(null);

  const addFiles = useCallback((files: FileList | File[]) => {
    const next = Array.from(files).map<Item>((file) => {
      const problem = validateFile(file.name, file.size);
      return {
        id: crypto.randomUUID(),
        file,
        status: problem ? "error" : "queued",
        message: problem ?? undefined,
      };
    });
    setItems((prev) => [...prev, ...next]);
  }, []);

  const update = (id: string, patch: Partial<Item>) =>
    setItems((prev) => prev.map((it) => (it.id === id ? { ...it, ...patch } : it)));

  async function startUpload() {
    setBusy(true);
    for (const item of items.filter((i) => i.status === "queued")) {
      update(item.id, { status: "uploading", message: undefined });
      try {
        const message = await uploadOne(item.file);
        update(item.id, { status: "done", message });
      } catch (err) {
        update(item.id, { status: "error", message: err instanceof Error ? err.message : "Upload failed." });
      }
    }
    setBusy(false);
  }

  const queued = items.filter((i) => i.status === "queued").length;

  return (
    <div className="space-y-6">
      <div
        role="button"
        tabIndex={0}
        onClick={() => inputRef.current?.click()}
        onKeyDown={(e) => (e.key === "Enter" || e.key === " ") && inputRef.current?.click()}
        onDragOver={(e) => {
          e.preventDefault();
          setDragging(true);
        }}
        onDragLeave={() => setDragging(false)}
        onDrop={(e) => {
          e.preventDefault();
          setDragging(false);
          addFiles(e.dataTransfer.files);
        }}
        className={`flex cursor-pointer flex-col items-center justify-center rounded-xl border-2 border-dashed px-6 py-14 text-center transition-colors ${
          dragging
            ? "border-emerald-500 bg-emerald-50 dark:bg-emerald-950/30"
            : "border-zinc-300 hover:border-zinc-400 dark:border-zinc-700 dark:hover:border-zinc-500"
        }`}
      >
        <svg aria-hidden className="mb-3 h-10 w-10 text-zinc-400" fill="none" viewBox="0 0 24 24" stroke="currentColor" strokeWidth={1.5}>
          <path strokeLinecap="round" strokeLinejoin="round" d="M12 16V4m0 0-4 4m4-4 4 4M4 16v2a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2v-2" />
        </svg>
        <p className="font-medium">Drop files here or click to browse</p>
        <p className="mt-1 text-sm text-zinc-500">CSV, JSON or TXT · up to {MAX_FILE_BYTES / 1024 / 1024} MB each</p>
        <input
          ref={inputRef}
          type="file"
          multiple
          accept=".csv,.json,.txt,text/csv,application/json,text/plain"
          className="hidden"
          onChange={(e) => {
            if (e.target.files) addFiles(e.target.files);
            e.target.value = "";
          }}
        />
      </div>

      {items.length > 0 && (
        <ul className="divide-y divide-zinc-200 rounded-xl border border-zinc-200 dark:divide-zinc-800 dark:border-zinc-800">
          {items.map((item) => (
            <li key={item.id} className="flex items-center gap-3 px-4 py-3">
              <span className="w-12 shrink-0 rounded bg-zinc-100 py-0.5 text-center font-mono text-xs uppercase dark:bg-zinc-800">
                {getExtension(item.file.name) || "?"}
              </span>
              <div className="min-w-0 flex-1">
                <p className="truncate text-sm font-medium">{item.file.name}</p>
                <p className={`text-xs ${item.status === "error" ? "text-red-600" : "text-zinc-500"}`}>
                  {formatBytes(item.file.size)}
                  {item.message ? ` · ${item.message}` : ""}
                </p>
              </div>
              <StatusBadge status={item.status} />
              {item.status !== "uploading" && (
                <button
                  type="button"
                  aria-label={`Remove ${item.file.name}`}
                  onClick={() => setItems((prev) => prev.filter((i) => i.id !== item.id))}
                  className="text-zinc-400 hover:text-zinc-700 dark:hover:text-zinc-200"
                >
                  ✕
                </button>
              )}
            </li>
          ))}
        </ul>
      )}

      <div className="flex items-center justify-end gap-3">
        {items.length > 0 && (
          <button
            type="button"
            disabled={busy}
            onClick={() => setItems([])}
            className="rounded-lg px-4 py-2 text-sm text-zinc-600 hover:bg-zinc-100 disabled:opacity-50 dark:text-zinc-300 dark:hover:bg-zinc-800"
          >
            Clear
          </button>
        )}
        <button
          type="button"
          disabled={busy || queued === 0}
          onClick={startUpload}
          className="rounded-lg bg-zinc-900 px-5 py-2 text-sm font-medium text-white hover:bg-zinc-700 disabled:cursor-not-allowed disabled:opacity-40 dark:bg-white dark:text-zinc-900 dark:hover:bg-zinc-200"
        >
          {busy ? "Uploading…" : `Upload${queued ? ` ${queued} file${queued > 1 ? "s" : ""}` : ""}`}
        </button>
      </div>
    </div>
  );
}

function StatusBadge({ status }: { status: Status }) {
  const styles: Record<Status, string> = {
    queued: "bg-zinc-100 text-zinc-600 dark:bg-zinc-800 dark:text-zinc-300",
    uploading: "bg-amber-100 text-amber-800 dark:bg-amber-900/40 dark:text-amber-300",
    done: "bg-emerald-100 text-emerald-800 dark:bg-emerald-900/40 dark:text-emerald-300",
    error: "bg-red-100 text-red-700 dark:bg-red-900/40 dark:text-red-300",
  };
  const label: Record<Status, string> = { queued: "Ready", uploading: "Uploading", done: "Done", error: "Error" };
  return <span className={`shrink-0 rounded-full px-2.5 py-0.5 text-xs font-medium ${styles[status]}`}>{label[status]}</span>;
}
