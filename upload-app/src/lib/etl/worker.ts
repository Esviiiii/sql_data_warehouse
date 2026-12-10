import "server-only";
import { getSupabaseAdmin } from "@/lib/supabase-server";
import { batches, parseFile } from "@/lib/etl/parse";

/** Records per landing RPC call; keeps each request well under PostgREST's body limit. */
const LAND_BATCH_SIZE = 2000;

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

/**
 * Drains the upload queue: claim → download → parse → land in batches → load into bronze.
 * Stops when the queue is empty or the time budget is spent (unclaimed uploads wait for the next run;
 * an upload interrupted mid-run is reclaimed once its claim goes stale).
 */
export async function runEtl({ budgetMs = 240_000, maxUploads = 50 } = {}): Promise<UploadResult[]> {
  const supabase = getSupabaseAdmin();
  const deadline = Date.now() + budgetMs;
  const results: UploadResult[] = [];

  while (Date.now() < deadline && results.length < maxUploads) {
    const { data, error } = await supabase.rpc("etl_claim_upload");
    if (error) throw new Error(`etl_claim_upload failed: ${error.message}`);
    const upload = (data as ClaimedUpload[] | null)?.[0];
    if (!upload) break;
    results.push(await processUpload(upload));
  }
  return results;
}

async function processUpload(upload: ClaimedUpload): Promise<UploadResult> {
  const supabase = getSupabaseAdmin();
  const base = { id: upload.id, name: upload.original_name };
  try {
    const { data: blob, error: dlError } = await supabase.storage.from(upload.bucket).download(upload.storage_path);
    if (dlError || !blob) throw new Error(`Download failed: ${dlError?.message ?? "empty response"}`);
    const text = await blob.text();

    let landed = 0;
    for (const batch of batches(parseFile(text, upload.file_type), LAND_BATCH_SIZE)) {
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
