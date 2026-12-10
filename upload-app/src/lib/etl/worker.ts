import "server-only";
import { getSupabaseAdmin } from "@/lib/supabase-server";
import { batches, parseFile, parseWorkbook } from "@/lib/etl/parse";
import { pullFlightStatus, type PullResult } from "@/lib/kafka/consumer";

/** Records per landing RPC call; keeps each request well under PostgREST's body limit. */
const LAND_BATCH_SIZE = 2000;

/** Time kept back from the bronze loop so the silver/gold refresh can still run in the same invocation. */
const REFRESH_RESERVE_MS = 45_000;

/** How long to wait before asking again when another worker's refresh is in progress. */
const BUSY_RETRY_MS = 5_000;

/** Longest a Kafka pull may take before the uploads and the refresh get the rest of the budget. */
const STREAM_BUDGET_MS = 60_000;

interface ClaimedUpload {
  id: string;
  bucket: string;
  storage_path: string;
  original_name: string;
  file_type: string;
  attempts: number;
}

export interface UploadResult {
  id: string;
  name: string;
  status: "processed" | "landed" | "failed";
  detail: Record<string, unknown>;
}

export interface StepResult {
  step: string;
  ms: number;
  rows?: number;
  quarantined_open?: number;
}

export interface RefreshResult {
  runId: number;
  uploads: string[];
  status: "succeeded" | "failed" | "requeued";
  steps: StepResult[];
  error?: string;
}

export interface EtlResult {
  /** The Kafka pull, when `stream` was set and Kafka is configured */
  stream: PullResult | null;
  uploads: UploadResult[];
  refreshes: RefreshResult[];
}

/**
 * Runs the whole pipeline:
 *  0. With `stream`: drains the Kafka flight-status topic into bronze (see lib/kafka/consumer.ts).
 *  1. Drains the upload queue: claim → download → parse → land in batches → load into bronze (with lineage).
 *  2. Refreshes silver + quarantine and gold for everything that reached bronze (this run or an earlier one),
 *     uploads and stream messages alike.
 *
 * Stops when there is no more work or the time budget is spent. Unclaimed uploads wait for the next run;
 * an upload or refresh interrupted mid-run is reclaimed once it goes stale.
 * `full` runs every silver and gold step even when no upload is waiting.
 */
export async function runEtl({ budgetMs = 240_000, maxUploads = 50, full = false, stream = false } = {}): Promise<EtlResult> {
  const supabase = getSupabaseAdmin();
  const deadline = Date.now() + budgetMs;
  const uploads: UploadResult[] = [];

  // A failed pull is recorded on landing.stream_state and doesn't stop the uploads.
  let pulled: PullResult | null = null;
  if (stream) {
    try {
      pulled = await pullFlightStatus({ budgetMs: Math.min(STREAM_BUDGET_MS, budgetMs - REFRESH_RESERVE_MS) });
    } catch (err) {
      console.error("[etl] Kafka pull failed:", err);
    }
  }

  while (Date.now() < deadline - REFRESH_RESERVE_MS && uploads.length < maxUploads) {
    const { data, error } = await supabase.rpc("etl_claim_upload");
    if (error) throw new Error(`etl_claim_upload failed: ${error.message}`);
    const upload = (data as ClaimedUpload[] | null)?.[0];
    if (!upload) break;
    uploads.push(await processUpload(upload));
  }

  // Loop so uploads that reached bronze while a refresh was running are picked up too.
  const refreshes: RefreshResult[] = [];
  let wantFull = full;
  while (Date.now() < deadline) {
    const refresh = await runRefresh(deadline, wantFull);
    if (refresh === "busy") {
      // Another worker is refreshing; our uploads are next once it finishes.
      await new Promise((resolve) => setTimeout(resolve, BUSY_RETRY_MS));
      continue;
    }
    wantFull = false;
    if (!refresh) break;
    refreshes.push(refresh);
    if (refresh.status !== "succeeded") break;
  }
  return { stream: pulled, uploads, refreshes };
}

async function processUpload(upload: ClaimedUpload): Promise<UploadResult> {
  const supabase = getSupabaseAdmin();
  const base = { id: upload.id, name: upload.original_name };
  try {
    const { data: blob, error: dlError } = await supabase.storage.from(upload.bucket).download(upload.storage_path);
    if (dlError || !blob) throw new Error(`Download failed: ${dlError?.message ?? "empty response"}`);
    const records = upload.file_type === "xlsx"
      ? await parseWorkbook(blob)
      : parseFile(await blob.text(), upload.file_type);

    let landed = 0;
    for (const batch of batches(records, LAND_BATCH_SIZE)) {
      const { error } = await supabase.rpc("etl_land_batch", {
        p_upload_id: upload.id,
        p_first_row: landed + 1,
        p_records: batch,
      });
      if (error) throw new Error(`Landing rows ${landed + 1}-${landed + batch.length} failed: ${error.message}`);
      landed += batch.length;
    }

    const { data, error } = await supabase.rpc("etl_finish_upload", { p_upload_id: upload.id });
    if (error) throw new Error(`Bronze load failed: ${error.message}`);
    const detail = data as Record<string, unknown>;
    console.info(`[etl] ${upload.original_name}:`, detail);
    return { ...base, status: detail.status === "processed" ? "processed" : "landed", detail };
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    console.error(`[etl] ${upload.original_name} failed:`, message);
    const { error } = await supabase.rpc("etl_fail_upload", { p_upload_id: upload.id, p_error: message });
    if (error) console.error("[etl] could not record failure:", error.message);
    return { ...base, status: "failed", detail: { error: message } };
  }
}

/**
 * One refresh run: silver + quarantine for the datasets that changed (and everything after them), then gold.
 * Each step is its own RPC and transaction, so a failed step leaves earlier steps applied and gold unchanged
 * until the next successful run. Returns null when nothing is waiting, "busy" when another refresh is running.
 */
async function runRefresh(deadline: number, full: boolean): Promise<RefreshResult | "busy" | null> {
  const supabase = getSupabaseAdmin();
  const { data, error } = await supabase.rpc("etl_start_refresh", { p_full: full });
  if (error) throw new Error(`etl_start_refresh failed: ${error.message}`);
  const run = data as { run_id: number; steps: string[]; uploads: string[]; busy?: boolean } | null;
  if (!run) return null;
  if (run.busy) return "busy";

  const result: RefreshResult = { runId: run.run_id, uploads: run.uploads, status: "succeeded", steps: [] };
  let failure: string | undefined;
  let requeue = false;

  for (const step of run.steps) {
    if (Date.now() >= deadline) {
      failure = `Time budget spent before step ${step}; uploads re-queued for the next run`;
      requeue = true;
      break;
    }
    const { data: stepData, error: stepError } = await supabase.rpc("etl_run_step", {
      p_run_id: run.run_id,
      p_step: step,
    });
    if (stepError) {
      failure = `Step ${step} failed: ${stepError.message}`;
      break;
    }
    result.steps.push(stepData as StepResult);
  }

  const { error: finishError } = await supabase.rpc("etl_finish_refresh", {
    p_run_id: run.run_id,
    p_error: failure ?? null,
    p_requeue: requeue,
  });
  // If this fails the run stays RUNNING until it goes stale; the next start re-queues its uploads.
  if (finishError) console.error(`[etl] could not close refresh run ${run.run_id}:`, finishError.message);

  if (failure) {
    result.status = requeue ? "requeued" : "failed";
    result.error = failure;
    console.error(`[etl] refresh run ${run.run_id}:`, failure);
  } else {
    console.info(`[etl] refresh run ${run.run_id} succeeded:`, result.steps);
  }
  return result;
}
