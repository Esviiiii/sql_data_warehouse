"use client";

import { useState, type FormEvent } from "react";
import { isKafkaUploadFile, KAFKA_UPLOAD_EXTENSIONS, MAX_KAFKA_UPLOAD_BYTES } from "@/lib/kafka/upload-config";

export default function KafkaUpload() {
  const [publishing, setPublishing] = useState(false);
  const [notice, setNotice] = useState<{ text: string; error: boolean } | null>(null);
  const [hintDismissed, setHintDismissed] = useState(false);

  async function publish(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (publishing) return;
    const form = event.currentTarget;
    const fields = new FormData(form);
    const file = fields.get("file");
    if (!(file instanceof File) || !isKafkaUploadFile(file.name) || !file.size ||
        file.size > MAX_KAFKA_UPLOAD_BYTES) {
      setNotice({ text: "Choose a non-empty flight-status CSV or XLSX file up to 4 MB.", error: true });
      return;
    }

    const body = new FormData();
    body.set("file", file);
    setPublishing(true);
    setNotice(null);
    try {
      const response = await fetch("/api/stream/upload", {
        method: "POST",
        headers: { Authorization: `Bearer ${fields.get("key")}` },
        body,
      });
      const result = await response.json().catch(() => null);
      if (!response.ok || !result) {
        setNotice({
          text: result?.error ?? "The publish result is unknown. Check the stream before replaying.",
          error: true,
        });
        return;
      }
      form.reset();
      const count = Number(result.published);
      setNotice({
        text: `Published ${count.toLocaleString()} ${count === 1 ? "event" : "events"} to ${result.topic}. Use Pull now to load them into the warehouse.`,
        error: false,
      });
    } catch {
      setNotice({ text: "The publish result is unknown. Check the stream before replaying.", error: true });
    } finally {
      setPublishing(false);
    }
  }

  return (
    <section aria-labelledby="kafka-upload-heading" className="rounded-2xl border border-line bg-surface p-5 sm:p-7">
      <h2 id="kafka-upload-heading" className="text-lg font-semibold text-ink">Upload flight-status events</h2>
      <form method="post" onSubmit={publish} className="mt-5">
        <fieldset disabled={publishing} className="grid gap-4 sm:grid-cols-2">
          <div className="grid min-w-0 gap-2 text-sm font-medium text-ink">
            <div className="relative flex items-center gap-2">
              <label htmlFor="kafka-upload-file">Flight-status file</label>
              <span className="group" onMouseEnter={() => setHintDismissed(false)}>
                <button
                  type="button"
                  aria-label="Flight-status file requirements"
                  aria-describedby="kafka-upload-hint"
                  onFocus={() => setHintDismissed(false)}
                  onClick={(event) => {
                    event.currentTarget.focus();
                    setHintDismissed(false);
                  }}
                  onKeyDown={(event) => {
                    if (event.key === "Escape") setHintDismissed(true);
                  }}
                  className="grid size-4 place-items-center rounded-full border border-current text-[10px] leading-none text-muted focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-signal"
                >
                  <span aria-hidden>?</span>
                </button>
                <span
                  id="kafka-upload-hint"
                  role="tooltip"
                  className={`invisible absolute top-full left-0 z-10 w-64 max-w-full rounded-lg border border-line bg-surface px-3 py-2 text-xs font-normal leading-relaxed text-ink shadow-sm ${hintDismissed ? "" : "group-hover:visible group-focus-within:visible"}`}
                >
                  Upload a CSV or XLSX with one event per row in the first column. Maximum 4 MB.
                </span>
              </span>
            </div>
            <input id="kafka-upload-file" type="file" name="file" accept={KAFKA_UPLOAD_EXTENSIONS.join(",")} required aria-describedby="kafka-upload-hint"
              className="w-full min-w-0 rounded-lg border border-line px-3 py-2 text-sm file:mr-3 file:font-semibold" />
          </div>
          <label className="grid min-w-0 gap-2 text-sm font-medium text-ink">
            Kafka upload key
            <input type="password" name="key" autoComplete="off" required
              className="w-full rounded-lg border border-line px-3 py-2 text-sm" />
          </label>
          <button type="submit" className="justify-self-start rounded-lg bg-ink px-4 py-2 text-sm font-semibold text-background hover:bg-ink/90 focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-signal disabled:opacity-40">
            {publishing ? "Publishing…" : "Publish to Kafka"}
          </button>
        </fieldset>
      </form>
      {notice && (
        <p role={notice.error ? "alert" : "status"} className={`mt-4 text-sm ${notice.error ? "text-danger" : "text-ink"}`}>
          {notice.text}
        </p>
      )}
    </section>
  );
}
