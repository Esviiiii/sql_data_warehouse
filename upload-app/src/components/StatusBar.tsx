"use client";

import { useCallback, useEffect, useState } from "react";
import type { Check, CheckState } from "@/app/api/health/route";

type Display = CheckState | "checking";

const POLL_MS = 30_000;

const DOT: Record<Display, string> = {
  ok: "bg-csv",
  down: "bg-danger",
  unconfigured: "bg-muted",
  checking: "bg-muted animate-pulse",
};

const WORD: Record<Display, string> = {
  ok: "Operational",
  down: "Down",
  unconfigured: "Not configured",
  checking: "Checking…",
};

const PLACEHOLDER: Check[] = [
  { id: "database", label: "Database", state: "ok", detail: "" },
  { id: "storage", label: "Storage", state: "ok", detail: "" },
  { id: "kafka", label: "Kafka", state: "ok", detail: "" },
];

export default function StatusBar() {
  const [api, setApi] = useState<{ state: Display; detail: string; latencyMs?: number }>({ state: "checking", detail: "" });
  const [checks, setChecks] = useState<Check[] | null>(null);
  const [checkedAt, setCheckedAt] = useState<Date | null>(null);
  const [busy, setBusy] = useState(false);

  const run = useCallback(async () => {
    setBusy(true);
    const started = performance.now();
    try {
      const res = await fetch("/api/health", { cache: "no-store" });
      const latencyMs = Math.round(performance.now() - started);
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      const body: { checks: Check[] } = await res.json();
      setApi({ state: "ok", detail: "Responding", latencyMs });
      setChecks(body.checks);
    } catch (err) {
      const detail = err instanceof Error ? err.message : "Unreachable";
      setApi({ state: "down", detail: `Unreachable (${detail})` });
      setChecks((prev) => (prev ?? PLACEHOLDER).map((c) => ({ ...c, state: "down", detail: "Unknown: API unreachable", latencyMs: undefined })));
    } finally {
      setCheckedAt(new Date());
      setBusy(false);
    }
  }, []);

  useEffect(() => {
    // Initial check plus polling; state is only set after the fetch resolves.
    // eslint-disable-next-line react-hooks/set-state-in-effect
    run();
    const t = setInterval(run, POLL_MS);
    return () => clearInterval(t);
  }, [run]);

  const rows: { id: string; label: string; state: Display; detail: string; latencyMs?: number }[] = [
    { id: "api", label: "API", ...api },
    ...(checks ?? PLACEHOLDER.map((c) => ({ ...c, state: "checking" as Display }))),
  ];
  const down = rows.filter((r) => r.state === "down").length;
  const summary = rows.some((r) => r.state === "checking")
    ? "Checking systems…"
    : down
      ? `${down} system${down > 1 ? "s" : ""} down`
      : "All systems operational";

  return (
    <section aria-label="System status" className="mb-6">
      <div className="mb-2 flex items-baseline justify-between px-1 text-sm">
        <span className={`font-medium ${down ? "text-danger" : "text-ink"}`} aria-live="polite">
          {summary}
        </span>
        <span className="flex items-center gap-3 text-muted">
          {checkedAt && (
            <span className="hidden sm:inline">
              Checked {checkedAt.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" })}
            </span>
          )}
          <button
            type="button"
            onClick={run}
            disabled={busy}
            className="rounded underline-offset-4 hover:text-ink hover:underline disabled:opacity-50 disabled:hover:no-underline focus-visible:outline-2 focus-visible:outline-signal"
          >
            {busy ? "Checking…" : "Recheck"}
          </button>
        </span>
      </div>
      <ul className="grid grid-cols-2 gap-px overflow-hidden rounded-2xl border border-line bg-line lg:grid-cols-4">
        {rows.map((r) => (
          <li key={r.id} className="bg-surface px-4 py-3.5" title={r.detail || undefined}>
            <div className="flex items-center gap-2">
              <span aria-hidden className={`h-2 w-2 shrink-0 rounded-full ${DOT[r.state]}`} />
              <span className="text-sm font-medium text-ink">{r.label}</span>
              {r.latencyMs !== undefined && r.state === "ok" && (
                <span className="ml-auto text-xs tabular-nums text-muted">{r.latencyMs} ms</span>
              )}
            </div>
            <p className={`mt-1 truncate text-xs ${r.state === "down" ? "text-danger" : "text-muted"}`}>
              {r.state === "down" && r.detail ? r.detail : WORD[r.state]}
            </p>
          </li>
        ))}
      </ul>
    </section>
  );
}
