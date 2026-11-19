import { getSupabaseAdmin } from "@/lib/supabase-server";
import { STORAGE_BUCKET } from "@/lib/upload-config";

export type CheckState = "ok" | "down" | "unconfigured";

export interface Check {
  id: string;
  label: string;
  state: CheckState;
  detail: string;
  latencyMs?: number;
}

const TIMEOUT_MS = 5000;

async function timed(id: string, label: string, run: () => Promise<string>): Promise<Check> {
  const started = performance.now();
  try {
    const detail = await Promise.race([
      run(),
      new Promise<never>((_, reject) => setTimeout(() => reject(new Error("Timed out")), TIMEOUT_MS)),
    ]);
    return { id, label, state: "ok", detail, latencyMs: Math.round(performance.now() - started) };
  } catch (err) {
    const detail = err instanceof Error ? err.message : "Check failed";
    return { id, label, state: "down", detail, latencyMs: Math.round(performance.now() - started) };
  }
}

function checkDatabase() {
  return timed("database", "Database", async () => {
    const { error } = await getSupabaseAdmin().from("file_uploads").select("id", { head: true }).limit(1);
    if (error) throw new Error(error.message);
    return "file_uploads reachable";
  });
}

function checkStorage() {
  return timed("storage", "Storage", async () => {
    const { error } = await getSupabaseAdmin().storage.getBucket(STORAGE_BUCKET);
    if (error) throw new Error(error.message);
    return `Bucket ${STORAGE_BUCKET} reachable`;
  });
}

/** Confluent Cloud REST API v3: GET /kafka/v3/clusters/{id} succeeds only if the cluster is up and the key is valid. */
function checkKafka(): Promise<Check> {
  const endpoint = process.env.CONFLUENT_REST_ENDPOINT?.replace(/\/+$/, "");
  const clusterId = process.env.CONFLUENT_CLUSTER_ID;
  const key = process.env.CONFLUENT_API_KEY;
  const secret = process.env.CONFLUENT_API_SECRET;
  if (!endpoint || !clusterId || !key || !secret) {
    return Promise.resolve({ id: "kafka", label: "Kafka", state: "unconfigured", detail: "Confluent credentials not set" });
  }
  return timed("kafka", "Kafka", async () => {
    const res = await fetch(`${endpoint}/kafka/v3/clusters/${encodeURIComponent(clusterId)}`, {
      headers: { Authorization: `Basic ${Buffer.from(`${key}:${secret}`).toString("base64")}` },
      cache: "no-store",
    });
    if (res.status === 401 || res.status === 403) throw new Error("Credentials rejected");
    if (!res.ok) throw new Error(`Cluster responded HTTP ${res.status}`);
    return `Cluster ${clusterId} connected`;
  });
}

export async function GET() {
  const checks = await Promise.all([checkDatabase(), checkStorage(), checkKafka()]);
  return Response.json({ checkedAt: new Date().toISOString(), checks }, { headers: { "Cache-Control": "no-store" } });
}
