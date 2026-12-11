import { readSheet } from "read-excel-file/node";
import { csvRows } from "../etl/parse";
import { getExtension } from "../upload-config";

const HEADERS = new Set(["message", "messages", "value", "payload", "json", "event"]);
const MAX_EVENT_BYTES = 256 * 1024;
const BATCH_BYTES = 512 * 1024;

interface ReplayMessage {
  key: string | null;
  value: string;
}

/** The replay export has one raw event per row, in the first column. */
export async function readReplayBatches(file: File): Promise<{ batches: ReplayMessage[][]; count: number }> {
  const rows = getExtension(file.name) === "xlsx"
    ? await readSheet(await file.arrayBuffer(), 1)
    : csvRows((await file.text()).replace(/^\uFEFF/, ""), ",");
  const batches: ReplayMessage[][] = [];
  let batch: ReplayMessage[] = [];
  let bytes = 0;
  let count = 0;
  let seenFirstValue = false;
  for (const [cell] of rows) {
    const value = String(cell ?? "").trim();
    if (!value) continue;
    if (!seenFirstValue) {
      seenFirstValue = true;
      if (HEADERS.has(value.toLowerCase())) continue;
    }

    let key: string | null = null;
    try {
      const event = JSON.parse(value);
      if (typeof event?.flight_id === "string" || typeof event?.flight_id === "number") {
        key = String(event.flight_id).trim().toUpperCase() || null;
      }
    } catch {
      // Keep malformed events so the warehouse can quarantine them.
    }
    const size = Buffer.byteLength(value) + Buffer.byteLength(key ?? "") + 512;
    if (size > MAX_EVENT_BYTES) throw new Error("A row exceeds the 256 KB Kafka event limit.");
    if (bytes + size > BATCH_BYTES) {
      batches.push(batch);
      batch = [];
      bytes = 0;
    }
    batch.push({ key, value });
    bytes += size;
    count++;
  }
  if (batch.length) batches.push(batch);
  if (!count) throw new Error("The file does not contain any events.");
  return { batches, count };
}
