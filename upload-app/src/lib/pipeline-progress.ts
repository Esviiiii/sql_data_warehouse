/**
 * Upload progress timeline: Uploaded → Staging → Bronze → Silver → Gold.
 * Kafka is a source, not a stage of an upload: flight-status messages have their own panel
 * (components/StreamPanel.tsx).
 * Built on the server from public.etl_upload_progress(); the upload page only renders it.
 * No server-only imports, so the client can import the types.
 */

export type StageState = "pending" | "active" | "done" | "failed" | "skipped" | "unavailable";

export interface Stage {
  key: string;
  label: string;
  state: StageState;
  startedAt?: string;
  finishedAt?: string;
  detail?: string;
  substeps?: Stage[];
}

export interface UploadProgress {
  id: string;
  /** One line for the file row */
  summary: { text: string; tone: "muted" | "ok" | "bad" };
  /** Nothing left to wait for: stop polling */
  settled: boolean;
  stages: Stage[];
}

interface StepResult {
  step: string;
  ms?: number;
  rows?: number;
  quarantined_open?: number;
  started_at?: string;
  finished_at?: string;
}

/** A row of public.etl_upload_progress() */
export interface RawUploadProgress {
  id: string;
  name: string;
  status: "uploaded" | "processing" | "landed" | "processed" | "failed";
  error: string | null;
  dataset: string | null;
  target_table: string | null;
  rows_landed: number | null;
  rows_loaded: number | null;
  rows_rejected: number | null;
  pipeline_status: "pending" | "running" | "succeeded" | "failed" | "skipped" | null;
  pipeline_error: string | null;
  created_at: string;
  started_at: string | null;
  landed_at: string | null;
  processed_at: string | null;
  pipeline_finished_at: string | null;
  run: {
    id: number;
    status: "RUNNING" | "SUCCEEDED" | "FAILED";
    started_at: string;
    finished_at: string | null;
    error: string | null;
    steps_planned: string[];
    step_results: StepResult[];
  } | null;
}

const STEP_LABELS: Record<string, string> = {
  silver_airports: "Airports",
  silver_airlines: "Airlines",
  silver_flights: "Flights",
  silver_passengers: "Passengers",
  silver_corporate_sales: "Corporate sales",
  silver_travel_agency_sales: "Travel agency sales",
  silver_flight_status: "Flight status (Kafka)",
  gold_dimensions: "Dimensions",
  gold_flight_status: "Flight status fact",
  gold_facts: "Sales fact",
};

const n = (v: number | null | undefined) => (v ?? 0).toLocaleString("en-US");

export function buildProgress(r: RawUploadProgress): UploadProgress {
  const inWorker = r.status === "uploaded" || r.status === "processing";
  // A failed load rolls back, so the error message says which stage it failed in.
  const loadFailedIn = r.status === "failed" ? (r.error?.startsWith("Bronze load failed") ? "bronze" : "staging") : null;

  const uploaded: Stage = { key: "upload", label: "Uploaded", state: "done", finishedAt: r.created_at };

  const staging: Stage = {
    key: "staging",
    label: "Staging (landing zone)",
    startedAt: r.started_at ?? undefined,
    state: "pending",
  };
  if (!inWorker && r.landed_at) {
    Object.assign(staging, { state: "done", finishedAt: r.landed_at, detail: `${n(r.rows_landed)} records landed` });
  } else if (loadFailedIn === "staging") {
    Object.assign(staging, { state: "failed", detail: r.error ?? "Failed" });
  } else if (loadFailedIn === "bronze") {
    // Landing finished; its timestamp rolled back with the failed bronze load.
    staging.state = "done";
  } else if (r.status === "processing") {
    staging.state = "active";
  }

  const bronze: Stage = { key: "bronze", label: "Bronze", state: "pending" };
  if (r.status === "processed") {
    Object.assign(bronze, {
      state: "done",
      startedAt: r.landed_at ?? undefined,
      finishedAt: r.processed_at ?? undefined,
      detail: `${n(r.rows_loaded)} rows → ${r.target_table ?? "bronze"}`,
    });
  } else if (r.status === "landed") {
    Object.assign(bronze, { state: "skipped", detail: "No bronze table for this file yet; kept in landing" });
  } else if (loadFailedIn === "bronze") {
    Object.assign(bronze, { state: "failed", detail: r.error ?? "Failed" });
  } else if (loadFailedIn === "staging") {
    bronze.state = "skipped";
  }

  const silver = layerStage("silver", "Silver (cleaning + quarantine)", r);
  const gold = layerStage("gold", "Gold", r);
  if (silver.state === "done" && r.pipeline_status === "succeeded" && r.rows_rejected != null) {
    silver.detail = r.rows_rejected > 0 ? `${n(r.rows_rejected)} rows of this file quarantined` : "No rows quarantined";
  }
  if (gold.state === "done") {
    const facts = gold.substeps?.find((s) => s.key === "gold_facts");
    if (facts?.detail) gold.detail = facts.detail.replace("rows in table", "sales in the fact table");
  }

  return {
    id: r.id,
    summary: summarize(r),
    settled: isSettled(r),
    stages: [uploaded, staging, bronze, silver, gold],
  };
}

/** Silver or gold: one sub-step per pipeline step of that layer in the upload's refresh run. */
function layerStage(layer: "silver" | "gold", label: string, r: RawUploadProgress): Stage {
  const stage: Stage = { key: layer, label, state: "pending" };

  if (r.status === "landed" || r.pipeline_status === "skipped" || r.status === "failed") {
    stage.state = "skipped";
    return stage;
  }
  if (r.status !== "processed") return stage;
  if (r.pipeline_status === "pending" || !r.run) {
    if (layer === "silver") stage.detail = "Queued";
    return stage;
  }

  const run = r.run;
  const results = new Map(run.step_results.map((s) => [s.step, s]));
  const failedStep = run.error?.match(/^Step (\S+) failed/)?.[1];
  const steps = run.steps_planned.filter((s) => s.startsWith(`${layer}_`));
  const firstOpen = run.steps_planned.find((s) => !results.has(s));

  stage.substeps = steps.map((step) => {
    const res = results.get(step);
    const sub: Stage = { key: step, label: STEP_LABELS[step] ?? step, state: "pending" };
    if (res) {
      sub.state = "done";
      sub.startedAt = res.started_at;
      sub.finishedAt = res.finished_at;
      const parts = [];
      if (res.rows != null) parts.push(`${n(res.rows)} rows in table`);
      if (res.quarantined_open != null) parts.push(`${n(res.quarantined_open)} open in quarantine`);
      if (!res.finished_at && res.ms != null) parts.push(`${n(res.ms)} ms`);
      sub.detail = parts.join(" · ") || undefined;
    } else if (step === failedStep) {
      sub.state = "failed";
      sub.detail = run.error ?? undefined;
    } else if (run.status === "RUNNING") {
      sub.state = step === firstOpen ? "active" : "pending";
    } else {
      sub.state = "skipped"; // the run ended before this step
    }
    return sub;
  });

  const subs = stage.substeps;
  if (subs.length === 0) {
    stage.state = "skipped";
  } else if (subs.some((s) => s.state === "failed")) {
    stage.state = "failed";
    stage.detail = run.error ?? undefined;
  } else if (subs.every((s) => s.state === "done")) {
    stage.state = "done";
  } else if (subs.some((s) => s.state === "done" || s.state === "active")) {
    stage.state = "active";
  } else if (run.status !== "RUNNING") {
    stage.state = "skipped";
    if (run.error) stage.detail = run.error;
  }

  stage.startedAt = layer === "silver" ? run.started_at : subs.find((s) => s.startedAt)?.startedAt;
  if (stage.state === "done") stage.finishedAt = subs[subs.length - 1].finishedAt;
  return stage;
}

function isSettled(r: RawUploadProgress) {
  if (r.status === "failed" || r.status === "landed") return true;
  return r.pipeline_status === "succeeded" || r.pipeline_status === "failed" || r.pipeline_status === "skipped";
}

function summarize(r: RawUploadProgress): UploadProgress["summary"] {
  if (r.status === "uploaded") return { text: "Waiting to load…", tone: "muted" };
  if (r.status === "processing") return { text: "Staging and loading into bronze…", tone: "muted" };
  if (r.status === "failed") return { text: `Load failed: ${r.error ?? "unknown error"}`, tone: "bad" };
  if (r.status === "landed") return { text: "Kept in landing: no bronze table for this file yet", tone: "muted" };
  const rows = `${n(r.rows_loaded)} rows`;
  switch (r.pipeline_status) {
    case "succeeded": {
      const rejected = r.rows_rejected ?? 0;
      return {
        text: rejected > 0 ? `${rows} · ${n(rejected)} quarantined · in Gold` : `${rows} · in Gold`,
        tone: "ok",
      };
    }
    case "failed":
      return { text: `Cleaning failed: ${r.pipeline_error ?? "unknown error"}`, tone: "bad" };
    case "skipped":
      return { text: `${rows} in bronze`, tone: "ok" };
    case "running":
      return { text: `${rows} in bronze · cleaning into silver and gold…`, tone: "muted" };
    default:
      return { text: `${rows} in bronze · queued for cleaning`, tone: "muted" };
  }
}
