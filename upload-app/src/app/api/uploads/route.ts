import { randomUUID } from "node:crypto";
import { getSupabaseAdmin } from "@/lib/supabase-server";
import { STORAGE_BUCKET, getExtension, validateFile } from "@/lib/upload-config";

/**
 * Step 1 of an upload: validate the file metadata and hand back a signed upload URL.
 * The browser then uploads the bytes directly to Supabase Storage (bypassing Vercel's body-size limit).
 */
export async function POST(request: Request) {
  let body: { fileName?: unknown; size?: unknown };
  try {
    body = await request.json();
  } catch {
    return Response.json({ error: "Invalid JSON body." }, { status: 400 });
  }

  const fileName = typeof body.fileName === "string" ? body.fileName.trim() : "";
  const size = typeof body.size === "number" ? body.size : -1;
  if (!fileName) return Response.json({ error: "fileName is required." }, { status: 400 });

  const problem = validateFile(fileName, size);
  if (problem) return Response.json({ error: problem }, { status: 400 });

  const ext = getExtension(fileName);
  const safeBase = fileName
    .slice(0, -(ext.length + 1))
    .replace(/[^a-zA-Z0-9._-]+/g, "_")
    .slice(0, 80) || "file";
  const day = new Date().toISOString().slice(0, 10); // YYYY-MM-DD
  const path = `${ext}/${day}/${randomUUID()}_${safeBase}.${ext}`;

  try {
    const supabase = getSupabaseAdmin();
    const { data, error } = await supabase.storage.from(STORAGE_BUCKET).createSignedUploadUrl(path);
    if (error) throw error;
    return Response.json({ bucket: STORAGE_BUCKET, path: data.path, token: data.token, signedUrl: data.signedUrl });
  } catch (err) {
    console.error("createSignedUploadUrl failed", err);
    const message = err instanceof Error ? err.message : "Could not prepare upload.";
    return Response.json({ error: message }, { status: 500 });
  }
}
