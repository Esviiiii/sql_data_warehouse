export const STORAGE_BUCKET = process.env.NEXT_PUBLIC_SUPABASE_BUCKET ?? "raw-uploads";

export const ALLOWED_EXTENSIONS = ["csv", "json", "txt", "xlsx"] as const;
export type AllowedExtension = (typeof ALLOWED_EXTENSIONS)[number];
export const FILE_TYPE_LABEL = ALLOWED_EXTENSIONS.map((ext) => ext.toUpperCase()).join(", ");

export const CONTENT_TYPES: Record<AllowedExtension, string> = {
  csv: "text/csv",
  json: "application/json",
  txt: "text/plain",
  xlsx: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
};

// Supabase Storage's default per-file limit on the free plan is 50 MB.
export const MAX_FILE_BYTES = 50 * 1024 * 1024;
export const MAX_UPLOAD_STATUS_IDS = 50;

export function getExtension(fileName: string): string {
  const dot = fileName.lastIndexOf(".");
  return dot === -1 ? "" : fileName.slice(dot + 1).toLowerCase();
}

export function isAllowedExtension(ext: string): ext is AllowedExtension {
  return (ALLOWED_EXTENSIONS as readonly string[]).includes(ext);
}

export function validateFile(name: string, size: number): string | null {
  const ext = getExtension(name);
  if (!isAllowedExtension(ext)) return `Unsupported file type ".${ext}". Use one of these formats: ${FILE_TYPE_LABEL}.`;
  if (size <= 0) return "File is empty.";
  if (size > MAX_FILE_BYTES) return `File is larger than ${MAX_FILE_BYTES / 1024 / 1024} MB.`;
  return null;
}
