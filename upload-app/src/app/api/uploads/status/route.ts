import { getSupabaseAdmin } from "@/lib/supabase-server";
import { buildProgress, type RawUploadProgress } from "@/lib/pipeline-progress";
import { MAX_UPLOAD_STATUS_IDS } from "@/lib/upload-config";

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

/**
 * Progress timeline of uploads registered by /api/uploads/complete.
 *   GET /api/uploads/status?ids=<uuid>,<uuid>
 * Only the ids the browser already holds are answered; nothing is listed.
 */
export async function GET(request: Request) {
  const ids = (new URL(request.url).searchParams.get("ids") ?? "")
    .split(",")
    .map((s) => s.trim())
    .filter((s) => UUID.test(s))
    .slice(0, MAX_UPLOAD_STATUS_IDS);
  if (ids.length === 0) return Response.json({ error: "Pass ids=<uuid>[,<uuid>…]." }, { status: 400 });

  try {
    const { data, error } = await getSupabaseAdmin().rpc("etl_upload_progress", { p_ids: ids });
    if (error) throw error;
    const uploads = ((data as RawUploadProgress[] | null) ?? []).map(buildProgress);
    return Response.json({ uploads }, { headers: { "Cache-Control": "no-store" } });
  } catch (err) {
    console.error("upload status failed", err);
    const message = err instanceof Error ? err.message : "Could not read upload status.";
    return Response.json({ error: message }, { status: 500 });
  }
}
