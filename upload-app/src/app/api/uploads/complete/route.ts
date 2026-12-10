import { after } from "next/server";
import { runEtl } from "@/lib/etl/worker";
import { getSupabaseAdmin } from "@/lib/supabase-server";
import { CONTENT_TYPES, STORAGE_BUCKET, getExtension, isAllowedExtension } from "@/lib/upload-config";

const UPLOADS_TABLE = "file_uploads";

// The ETL worker runs after the response is sent (see `after` below) and shares this limit.
export const maxDuration = 300;

/**
 * Step 2 of an upload: confirm the object landed in Storage and register it for the ETL.
 * If the `file_uploads` table hasn't been created yet, the upload still succeeds and `recorded` is false.
 */
export async function POST(request: Request) {
  let body: { path?: unknown; originalName?: unknown };
  try {
    body = await request.json();
  } catch {
    return Response.json({ error: "Invalid JSON body." }, { status: 400 });
  }
  const path = typeof body.path === "string" ? body.path : "";
  const originalName = typeof body.originalName === "string" ? body.originalName : "";
  const ext = getExtension(path);
  if (!path || !isAllowedExtension(ext) || path.includes("..")) {
    return Response.json({ error: "Invalid path." }, { status: 400 });
  }

  try {
    const supabase = getSupabaseAdmin();

    const slash = path.lastIndexOf("/");
    const { data: listing, error: listError } = await supabase.storage
      .from(STORAGE_BUCKET)
      .list(path.slice(0, slash), { search: path.slice(slash + 1), limit: 1 });
    if (listError) throw listError;
    const object = listing?.find((o) => o.name === path.slice(slash + 1));
    if (!object) return Response.json({ error: "Uploaded file not found in storage." }, { status: 404 });

    const { data: row, error: insertError } = await supabase
      .from(UPLOADS_TABLE)
      .insert({
        bucket: STORAGE_BUCKET,
        storage_path: path,
        original_name: originalName || path.slice(slash + 1),
        file_type: ext,
        content_type: CONTENT_TYPES[ext],
        size_bytes: object.metadata?.size ?? null,
        status: "uploaded",
      })
      .select("id")
      .single();

    if (insertError) {
      console.warn(`Could not record upload in ${UPLOADS_TABLE}:`, insertError.message);
      return Response.json({ path, recorded: false, note: insertError.message });
    }
    // Land the file and load it into bronze right away; the cron in vercel.json is the safety net.
    after(async () => {
      try {
        await runEtl({ budgetMs: 240_000 });
      } catch (err) {
        console.error("[etl] post-upload run failed", err);
      }
    });
    return Response.json({ path, recorded: true, id: row.id });
  } catch (err) {
    console.error("complete upload failed", err);
    const message = err instanceof Error ? err.message : "Could not finalize upload.";
    return Response.json({ error: message }, { status: 500 });
  }
}
