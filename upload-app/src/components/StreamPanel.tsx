"use client";

import { useCallback, useEffect, useState } from "react";
import type { FlightStatusMessagesPage, StreamStatus } from "@/lib/stream-status";

const POLL_MS = 30_000;

const n = (v: number | null | undefined) => (v ?? 0).toLocaleString("en-US");

function ago(iso: string | null | undefined) {
  if (!iso) return "never";
  const s = Math.round((Date.now() - Date.parse(iso)) / 1000);
  if (s < 60) return "just now";
  if (s < 3600) return `${Math.floor(s / 60)} min ago`;
  if (s < 86_400) return `${Math.floor(s / 3600)} h ago`;
  return new Date(iso).toLocaleDateString([], { day: "numeric", month: "short", year: "numeric" });
}

const pct = (part: number, whole: number) => (whole ? `${((100 * part) / whole).toFixed(1)}%` : "–");

interface PullResponse {
  stream?: { received: number; inserted: number; durationMs: number; error?: string } | null;
  refreshes?: { runId: number; status: string; error?: string }[];
  error?: string;
}

export default function StreamPanel() {
  const [status, setStatus] = useState<StreamStatus | null>(null);
  const [loadError, setLoadError] = useState<string | null>(null);
  const [pulling, setPulling] = useState(false);
  const [resetting, setResetting] = useState(false);
  const [pullNote, setPullNote] = useState<{ text: string; bad: boolean } | null>(null);
  const [messagesOpen, setMessagesOpen] = useState(false);

  const load = useCallback(async () => {
    try {
      const res = await fetch("/api/stream", { cache: "no-store" });
      const body = await res.json();
      if (!res.ok) throw new Error(body.error ?? `HTTP ${res.status}`);
      setStatus(body as StreamStatus);
      setLoadError(null);
    } catch (err) {
      setLoadError(err instanceof Error ? err.message : "Could not load the stream status");
    }
  }, []);

  useEffect(() => {
    // eslint-disable-next-line react-hooks/set-state-in-effect
    load();
    const t = setInterval(load, POLL_MS);
    return () => clearInterval(t);
  }, [load]);

  async function pull() {
    setPulling(true);
    setPullNote(null);
    try {
      const res = await fetch("/api/stream", { method: "POST" });
      const body: PullResponse = await res.json();
      if (!res.ok) throw new Error(body.error ?? `HTTP ${res.status}`);
      const s = body.stream;
      const failedRun = body.refreshes?.find((r) => r.status !== "succeeded");
      if (s?.error) {
        setPullNote({ text: `Pull failed: ${s.error}`, bad: true });
      } else if (failedRun) {
        setPullNote({ text: `Refresh failed: ${failedRun.error ?? failedRun.status}`, bad: true });
      } else if (s) {
        const refreshed = body.refreshes?.length ? " · Silver and Gold refreshed" : "";
        setPullNote({
          text: s.received
            ? `Read ${n(s.received)} messages (${n(s.inserted)} new) in ${(s.durationMs / 1000).toFixed(1)} s${refreshed}`
            : `No new messages on the topic${refreshed}`,
          bad: false,
        });
      }
    } catch (err) {
      setPullNote({ text: err instanceof Error ? err.message : "Pull failed", bad: true });
    } finally {
      setPulling(false);
      load();
    }
  }

  async function reset() {
    const topic = status?.resetTopic;
    if (!topic || resetting || pulling) return;
    if (!window.confirm(`Permanently clear the current messages in "${topic}" and their flight-status data in the test warehouse?`)) return;

    setResetting(true);
    setPullNote(null);
    try {
      const res = await fetch("/api/stream/reset", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ topic }),
      });
      const body = await res.json();
      if (!res.ok) throw new Error(body.error ?? `Reset failed (HTTP ${res.status}).`);
      setMessagesOpen(false);
      setPullNote({ text: `Test stream reset. ${n(body.deleted)} Bronze messages removed.`, bad: false });
    } catch (err) {
      setPullNote({ text: err instanceof Error ? err.message : "Could not confirm the reset. Check the stream before trying again.", bad: true });
    } finally {
      await load();
      setResetting(false);
    }
  }

  const st = status?.state;
  const lagTotal = status?.lag?.reduce((sum, p) => sum + p.lag, 0);

  return (
    <section aria-labelledby="stream-heading" className="mt-12">
      <div className="mb-2 flex flex-wrap items-baseline gap-x-3 gap-y-1 px-1">
        <h2 id="stream-heading" className="text-sm font-medium text-ink">
          Flight status stream
        </h2>
        <span className="rounded-md bg-wash px-1.5 py-0.5 font-mono text-xs text-muted">
          Kafka · {status?.resetTopic ?? st?.topic ?? "flight-status"}
        </span>
        <span className="ml-auto flex items-center gap-3 text-sm text-muted">
          {st && <span className="hidden sm:inline">Last pull {ago(st.last_pull_at)}</span>}
          <button
            type="button"
            onClick={reset}
            disabled={!status?.resetTopic || !st || pulling || resetting}
            title={status?.resetTopic ? undefined : "Available only for a configured test stream"}
            className="rounded-lg border border-line px-3 py-1 text-xs font-semibold text-danger hover:bg-wash focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-signal disabled:opacity-40"
          >
            {resetting ? "Resetting…" : "Reset test stream"}
          </button>
          <button
            type="button"
            onClick={pull}
            disabled={pulling || resetting || !status?.configured || !st}
            className="rounded-lg bg-ink px-3 py-1 text-xs font-semibold text-background hover:bg-ink/90 focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-signal disabled:opacity-40"
          >
            {pulling ? "Pulling…" : "Pull now"}
          </button>
        </span>
      </div>

      <div className="overflow-hidden rounded-2xl border border-line bg-surface">
        {loadError && <p className="px-4 py-3.5 text-sm text-danger">{loadError}</p>}
        {!loadError && !status && <p className="px-4 py-3.5 text-sm text-muted">Loading…</p>}
        {status && !st && (
          <p className="px-4 py-3.5 text-sm text-muted">
            The stream tables aren&apos;t set up yet: apply <code className="text-ink">0005_kafka_flight_status.sql</code>.
          </p>
        )}
        {status && st && (
          <>
            {!status.configured && (
              <p className="border-b border-line px-4 py-2.5 text-xs text-muted">
                Kafka isn&apos;t configured for this deployment (CONFLUENT_* variables), so nothing new can be pulled.
              </p>
            )}

            <ol className="grid grid-cols-2 gap-px bg-line lg:grid-cols-4">
              <FlowCell
                label="Kafka topic"
                value={lagTotal == null ? "–" : lagTotal === 0 ? "Caught up" : `${n(lagTotal)} waiting`}
                detail={
                  status.lag
                    ? `${status.lag.length} partitions · ${n(status.lag.reduce((s, p) => s + p.high - p.low, 0))} messages`
                    : status.lagError
                      ? `Offsets unavailable: ${status.lagError}`
                      : "Not connected"
                }
                tone={lagTotal ? "active" : "ok"}
              />
              <FlowCell
                label="Bronze"
                value={`${n(st.bronze_messages)} messages`}
                detail={`Last arrived ${ago(st.last_ingest_at)}`}
              />
              <FlowCell
                label="Silver"
                value={`${n(st.silver_events)} events`}
                detail={st.quarantined_open ? `${n(st.quarantined_open)} quarantined` : "None quarantined"}
                tone={st.pending ? "active" : "ok"}
                note={st.pending ? "Refresh queued" : undefined}
              />
              <FlowCell
                label="Gold"
                value={`${n(st.gold.flights)} flights`}
                detail={`${pct(st.gold.on_time, st.gold.flights)} on time`}
                tone={st.last_run?.status === "FAILED" ? "bad" : "ok"}
                note={st.last_run?.status === "FAILED" ? `Last refresh failed: ${st.last_run.error ?? ""}` : undefined}
              />
            </ol>

            {(pullNote || st.last_pull_error) && (
              <p
                className={`border-t border-line px-4 py-2.5 text-xs ${(pullNote?.bad ?? true) ? "text-danger" : "text-csv"}`}
                aria-live="polite"
              >
                {pullNote?.text ?? `Last pull failed: ${st.last_pull_error}`}
              </p>
            )}

            {st.gold.flights > 0 && <Punctuality gold={st.gold} />}

            {st.quarantine_reasons.length > 0 && (
              <div className="border-t border-line px-4 py-3">
                <p className="text-xs font-medium text-ink">In quarantine</p>
                <ul className="mt-1.5 space-y-0.5 text-xs text-muted">
                  {st.quarantine_reasons.map((r) => (
                    <li key={r.reason} className="flex gap-2">
                      <span className="w-8 shrink-0 text-right tabular-nums text-ink">{n(r.count)}</span>
                      <span>{r.reason}</span>
                    </li>
                  ))}
                </ul>
              </div>
            )}

            <details
              className="border-t border-line px-4 py-3"
              open={messagesOpen}
              onToggle={(event) => setMessagesOpen(event.currentTarget.open)}
            >
              <summary className="w-fit cursor-pointer select-none rounded text-xs text-muted hover:text-ink focus-visible:outline-2 focus-visible:outline-signal">
                All messages ({n(st.bronze_messages)})
              </summary>
              {messagesOpen && (
                <MessageTable lastIngestAt={st.last_ingest_at} lastRunFinishedAt={st.last_run?.finished_at} />
              )}
            </details>
          </>
        )}
      </div>
    </section>
  );
}

const TONE_DOT = { ok: "bg-csv", active: "bg-signal animate-pulse", bad: "bg-danger" } as const;

function FlowCell({
  label,
  value,
  detail,
  note,
  tone = "ok",
}: {
  label: string;
  value: string;
  detail: string;
  note?: string;
  tone?: keyof typeof TONE_DOT;
}) {
  return (
    <li className="bg-surface px-4 py-3.5">
      <div className="flex items-center gap-2">
        <span aria-hidden className={`h-2 w-2 shrink-0 rounded-full ${TONE_DOT[tone]}`} />
        <span className="text-xs text-muted">{label}</span>
      </div>
      <p className="mt-1 text-sm font-medium tabular-nums text-ink">{value}</p>
      <p className="mt-0.5 truncate text-xs text-muted" title={detail}>
        {detail}
      </p>
      {note && (
        <p className={`mt-0.5 truncate text-xs ${tone === "bad" ? "text-danger" : "text-signal"}`} title={note}>
          {note}
        </p>
      )}
    </li>
  );
}

function Punctuality({ gold }: { gold: NonNullable<StreamStatus["state"]>["gold"] }) {
  const parts = [
    { key: "on_time", label: "On time", count: gold.on_time, bar: "bg-csv", text: "text-csv" },
    { key: "delayed", label: "Delayed", count: gold.delayed, bar: "bg-signal", text: "text-signal" },
    { key: "cancelled", label: "Cancelled", count: gold.cancelled, bar: "bg-danger", text: "text-danger" },
  ];
  return (
    <div className="border-t border-line px-4 py-3">
      <div className="flex h-1.5 overflow-hidden rounded-full bg-line" aria-hidden>
        {parts.map((p) => (
          <div key={p.key} className={p.bar} style={{ width: `${(100 * p.count) / gold.flights}%` }} />
        ))}
      </div>
      <p className="mt-2 flex flex-wrap gap-x-4 gap-y-1 text-xs text-muted">
        {parts.map((p) => (
          <span key={p.key}>
            <span className={`font-medium ${p.text}`}>{p.label}</span> {n(p.count)} ({pct(p.count, gold.flights)})
            {p.key === "delayed" && gold.avg_delay_minutes != null && ` · avg ${gold.avg_delay_minutes} min`}
          </span>
        ))}
      </p>
    </div>
  );
}

const OUTCOME = {
  clean: { text: "In Silver", cls: "text-csv" },
  quarantined: { text: "Quarantined", cls: "text-danger" },
  duplicate: { text: "Duplicate", cls: "text-muted" },
  pending: { text: "Waiting for refresh", cls: "text-signal" },
} as const;

const PAGE_BUTTON = "rounded-md border border-line px-2.5 py-1 hover:bg-wash focus-visible:outline-2 focus-visible:outline-signal disabled:opacity-40";

function MessageTable({
  lastIngestAt,
  lastRunFinishedAt,
}: {
  lastIngestAt: string | null;
  lastRunFinishedAt?: string | null;
}) {
  const [cursors, setCursors] = useState<(string | null)[]>([null]);
  const [result, setResult] = useState<{ cursor: string | null; page?: FlightStatusMessagesPage; error?: string } | null>(null);
  const [retry, setRetry] = useState(0);
  const cursor = cursors[cursors.length - 1];

  useEffect(() => {
    const controller = new AbortController();
    const query = cursor === null ? "" : `?before=${encodeURIComponent(cursor)}`;

    async function loadMessages() {
      try {
        const response = await fetch(`/api/stream/messages${query}`, { signal: controller.signal });
        const body = await response.json();
        if (!response.ok) throw new Error(body.error ?? "Could not load flight status messages.");
        if (!controller.signal.aborted) setResult({ cursor, page: body as FlightStatusMessagesPage });
      } catch (error) {
        if (!controller.signal.aborted) {
          setResult({ cursor, error: error instanceof Error ? error.message : "Could not load flight status messages." });
        }
      }
    }

    loadMessages();
    return () => controller.abort();
  }, [cursor, lastIngestAt, lastRunFinishedAt, retry]);

  const current = result?.cursor === cursor ? result : null;
  const messages = current?.page?.messages ?? [];
  const nextCursor = current?.page?.nextCursor;

  function retryLoad() {
    setResult(null);
    setRetry(retry + 1);
  }

  return (
    <div className="mt-2">
      {!current && <p role="status" className="py-2 text-xs text-muted">Loading messages…</p>}
      {current?.error && (
        <div className="flex flex-wrap items-center gap-2 py-2 text-xs">
          <p role="alert" className="text-danger">{current.error}</p>
          <button type="button" className={PAGE_BUTTON} onClick={retryLoad}>
            Retry
          </button>
        </div>
      )}
      {current?.page && messages.length === 0 && <p className="py-2 text-xs text-muted">No messages to display.</p>}
      {messages.length > 0 && (
        <div className="overflow-x-auto">
          <table className="w-full min-w-[34rem] text-left text-xs">
            <thead className="text-muted">
              <tr>
                <th className="py-1 pr-3 font-normal">Partition · offset</th>
                <th className="py-1 pr-3 font-normal">Event</th>
                <th className="py-1 pr-3 font-normal">Flight</th>
                <th className="py-1 pr-3 font-normal">Status</th>
                <th className="py-1 font-normal">Result</th>
              </tr>
            </thead>
            <tbody className="tabular-nums">
              {messages.map((m) => (
                <tr key={m.event_seq} className="border-t border-line/60 align-top">
                  <td className="py-1.5 pr-3 font-mono text-muted">
                    {m.partition} · {m.offset}
                  </td>
                  <td className="py-1.5 pr-3 font-mono text-ink">{m.event_id ?? "–"}</td>
                  <td className="py-1.5 pr-3 text-ink">
                    {m.flight_key ?? m.key ?? "–"}
                    {m.flight_date && <span className="text-muted"> · {m.flight_date}</span>}
                  </td>
                  <td className="py-1.5 pr-3 text-ink">
                    {m.status ?? "–"}
                    {m.status === "Delayed" && m.delay_minutes != null && <span className="text-muted"> · {m.delay_minutes} min</span>}
                  </td>
                  <td className={`py-1.5 ${OUTCOME[m.outcome].cls}`} title={m.rejection_reason ?? undefined}>
                    {OUTCOME[m.outcome].text}
                    {m.rejection_reason && <span className="block text-muted">{m.rejection_reason}</span>}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      {(cursors.length > 1 || nextCursor) && (
        <nav aria-label="Flight status message pages" className="mt-2 flex flex-wrap items-center justify-end gap-2 text-xs text-muted">
          <span role="status" className="mr-2">Page {n(cursors.length)}</span>
          <button
            type="button"
            aria-label="Previous page"
            className={PAGE_BUTTON}
            disabled={cursors.length === 1}
            onClick={() => setCursors(cursors.slice(0, -1))}
          >
            ←
          </button>
          <button
            type="button"
            aria-label="Next page"
            className={PAGE_BUTTON}
            disabled={!nextCursor}
            onClick={() => nextCursor && setCursors([...cursors, nextCursor])}
          >
            →
          </button>
        </nav>
      )}
    </div>
  );
}
