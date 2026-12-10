import { getSupabaseAdmin } from "@/lib/supabase-server";

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const MAX_IDS = 50;

/**
 * Pipeline progress of uploads registered by /api/uploads/complete.
 *   GET /api/uploads/status?ids=<uuid>,<uuid>
 * Only the ids the browser already holds are answered; nothing is listed.
 */
export async function GET(request: Request) {
  const ids = (new URL(request.url).searchParams.get("ids") ?? "")
    .split(",")
    .map((s) => s.trim())
    .filter((s) => UUID.test(s))
    .slice(0, MAX_IDS);
  if (ids.length === 0) return Response.json({ error: "Pass ids=<uuid>[,<uuid>…]." }, { status: 400 });

  try {
    const { data, error } = await getSupabaseAdmin()
      .from("file_uploads")
      .select("id, status, error, dataset, target_table, rows_loaded, pipeline_status, rows_rejected, pipeline_error")
      .in("id", ids);
    if (error) throw error;
    return Response.json({ uploads: data ?? [] }, { headers: { "Cache-Control": "no-store" } });
  } catch (err) {
    console.error("upload status failed", err);
    const message = err instanceof Error ? err.message : "Could not read upload status.";
    return Response.json({ error: message }, { status: 500 });
  }
}
