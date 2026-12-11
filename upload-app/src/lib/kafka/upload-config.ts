import { getExtension } from "../upload-config";

export const MAX_KAFKA_UPLOAD_BYTES = 4 * 1024 * 1024;
export const KAFKA_UPLOAD_EXTENSIONS = [".csv", ".xlsx"] as const;

export function isKafkaUploadFile(name: string): boolean {
  return KAFKA_UPLOAD_EXTENSIONS.some((extension) => extension === `.${getExtension(name)}`);
}
