import { after } from "next/server";
import { runEtl } from "@/lib/etl/worker";
import { getSupabaseAdmin } from "@/lib/supabase-server";
import { CONTENT_TYPES, STORAGE_BUCKET, getExtension, isAllowedExtension } from "@/lib/upload-config";

const UPLOADS_TABLE = "file_uploads";
const UPLOAD_PATH = /^[a-z]+\/\d{4}-\d{2}-\d{2}\/[0-9a-f-]{36}_[a-zA-Z0-9._-]{1,80}\.[a-z]+$/;
const LOOKUP_BATCH_SIZE = 25;

export const maxDuration = 300;

/** Submit uploaded files to the ETL queue in one database write. */
export async function POST(request: Request) {
  let body: { files?: unknown; path?: unknown; originalName?: unknown } | null;
  try {
    body = await request.json();
  } catch {
    return Response.json({ error: "Invalid JSON body." }, { status: 400 });
  }

  const legacy = body?.files === undefined;
  const files = legacy ? [body] : body?.files;
  if (!Array.isArray(files) || !files.length) {
    return Response.json({ error: "Select at least one uploaded file." }, { status: 400 });
  }
  const submissions = new Map<string, { originalName: string; contentType: string; fileType: string }>();
  for (const file of files) {
    const path = typeof file?.path === "string" ? file.path : "";
    const originalName = typeof file?.originalName === "string" ? file.originalName : "";
    const fileType = getExtension(path);
    if (!UPLOAD_PATH.test(path) || !isAllowedExtension(fileType) || !path.startsWith(`${fileType}/`)) {
      return Response.json({ error: "Invalid upload path." }, { status: 400 });
    }
    submissions.set(path, {
      originalName: originalName || path.slice(path.lastIndexOf("/") + 1),
      contentType: CONTENT_TYPES[fileType],
      fileType,
    });
  }

  try {
    const supabase = getSupabaseAdmin();
    const bucket = supabase.storage.from(STORAGE_BUCKET);
    const files = await Promise.all(
      Array.from(submissions, async ([path, file]) => ({ path, ...file, ...(await bucket.info(path)) })),
    );
    const unverified = files.find((file) => !file.data);
    if (unverified) {
      console.error("Could not verify uploaded file", unverified.error);
      return Response.json({ error: `Could not verify ${unverified.originalName} in storage.` }, { status: 502 });
    }

    const { data, error } = await supabase.from(UPLOADS_TABLE)
      .upsert(files.map(({ path, originalName, fileType, contentType, data }) => ({
        bucket: STORAGE_BUCKET,
        storage_path: path,
        original_name: originalName,
        file_type: fileType,
        content_type: contentType,
        size_bytes: data?.size ?? null,
        created_at: data?.createdAt ?? new Date().toISOString(),
        status: "uploaded",
      })), { onConflict: "storage_path", ignoreDuplicates: true })
      .select("id, storage_path");
    if (error) throw error;

    // A retried submission can include rows the first request already queued.
    const idsByPath = new Map(data.map((row) => [row.storage_path, row.id]));
    const existingPaths = [...submissions.keys()].filter((path) => !idsByPath.has(path));
    for (let start = 0; start < existingPaths.length; start += LOOKUP_BATCH_SIZE) {
      const { data, error } = await supabase.from(UPLOADS_TABLE)
        .select("id, storage_path")
        .in("storage_path", existingPaths.slice(start, start + LOOKUP_BATCH_SIZE));
      if (error) throw error;
      for (const row of data) idsByPath.set(row.storage_path, row.id);
    }
    if (idsByPath.size !== submissions.size) throw new Error("Could not find every queued upload.");

    after(async () => {
      try {
        await runEtl({ budgetMs: 240_000, maxUploads: Math.max(50, submissions.size) });
      } catch (err) {
        console.error("[etl] post-submit run failed", err);
      }
    });
    const uploads = Array.from(idsByPath, ([path, id]) => ({ path, id }));
    return Response.json(legacy ? { ...uploads[0], recorded: true } : { uploads });
  } catch (err) {
    console.error("upload submission failed", err);
    return Response.json({ error: "Could not confirm submission. Try submitting again." }, { status: 500 });
  }
}
