import { getSupabaseAdmin } from "@/lib/supabase-server";
import { getKafkaSettings, getResettableKafkaSettings } from "@/lib/kafka/config";
import { getFlightStatusLag } from "@/lib/kafka/consumer";
import { runEtl } from "@/lib/etl/worker";
import type { StreamStatus } from "@/lib/stream-status";

// POST waits for the pull and the refresh that follows it.
export const maxDuration = 300;

const LAG_TIMEOUT_MS = 15_000;

/**
 * Flight-status stream panel.
 *   GET  → what has arrived from Kafka and where it went (bronze / silver / quarantine / gold), plus lag
 *   POST → pull new messages now and refresh silver and gold (the daily cron does the same)
 */
export async function GET() {
  try {
    const { data, error } = await getSupabaseAdmin().rpc("etl_stream_status");
    // PGRST202: the function doesn't exist yet (0005_kafka_flight_status.sql not applied)
    if (error && error.code !== "PGRST202") throw error;
    const status = error ? null : (data as StreamStatus["state"]);

    const configured = getKafkaSettings() !== null;
    let lag: StreamStatus["lag"] = null;
    let lagError: string | undefined;
    if (configured) {
      try {
        lag = await Promise.race([
          getFlightStatusLag(),
          new Promise<never>((_, reject) => setTimeout(() => reject(new Error("Timed out")), LAG_TIMEOUT_MS)),
        ]);
      } catch (err) {
        lagError = err instanceof Error ? err.message : "Could not read topic offsets";
      }
    }

    const body: StreamStatus = { configured, resetTopic: getResettableKafkaSettings()?.topic ?? null, state: status, lag, lagError };
    return Response.json(body, { headers: { "Cache-Control": "no-store" } });
  } catch (err) {
    console.error("stream status failed", err);
    const message = err instanceof Error ? err.message : "Could not read stream status.";
    return Response.json({ error: message }, { status: 500 });
  }
}

export async function POST() {
  if (!getKafkaSettings()) {
    return Response.json({ error: "Kafka is not configured (CONFLUENT_* environment variables)." }, { status: 503 });
  }
  try {
    const { stream, refreshes } = await runEtl({ budgetMs: 240_000, stream: true });
    return Response.json({ stream, refreshes }, { headers: { "Cache-Control": "no-store" } });
  } catch (err) {
    console.error("stream pull failed", err);
    const message = err instanceof Error ? err.message : "Pull failed.";
    return Response.json({ error: message }, { status: 500 });
  }
}
