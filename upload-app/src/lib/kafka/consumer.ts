import "server-only";
import type { IHeaders, Kafka } from "kafkajs";
import { getSupabaseAdmin } from "@/lib/supabase-server";
import { FLIGHT_STATUS_DATASET, createKafka, getKafkaSettings, type KafkaSettings } from "@/lib/kafka/config";
import type { PartitionLag } from "@/lib/stream-status";

/** Messages per bronze write (one RPC and one offset commit each). */
const INGEST_CHUNK = 500;

export interface PullResult {
  topic: string;
  /** Messages read from Kafka in this pull */
  received: number;
  /** Of those, messages that were new to bronze (the rest were re-deliveries) */
  inserted: number;
  durationMs: number;
  error?: string;
}

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

function headersToJson(headers: IHeaders | undefined): Record<string, string | string[]> {
  const out: Record<string, string | string[]> = {};
  for (const [name, value] of Object.entries(headers ?? {})) {
    if (value === undefined) continue;
    out[name] = Array.isArray(value) ? value.map((v) => v.toString()) : value.toString();
  }
  return out;
}

/**
 * Reads every flight-status message the consumer group hasn't committed yet and writes it to
 * bronze.flight_status_events, then returns. Serverless functions can't hold a consumer open, so
 * each worker run drains the topic in one go:
 *
 *   1. Read each partition's end offset and the group's committed offset (admin API). Nothing waiting:
 *      return without joining the group.
 *   2. Join the group, read batches, write each chunk to bronze, commit its offsets.
 *   3. Stop once every partition has reached the end offset seen in step 1 (messages that arrive
 *      meanwhile wait for the next pull), or when the time budget is spent.
 *
 * Offsets are committed only after bronze has the messages, and bronze ignores a message it already has,
 * so a crash between the two re-reads a few messages without duplicating them.
 * Returns null when Kafka isn't configured.
 */
export async function pullFlightStatus({ budgetMs = 30_000, stallMs = 15_000 } = {}): Promise<PullResult | null> {
  const settings = getKafkaSettings();
  if (!settings) return null;

  const supabase = getSupabaseAdmin();
  const started = Date.now();
  const deadline = started + budgetMs;
  const kafka = createKafka(settings);

  let received = 0;
  let inserted = 0;
  let failure: string | undefined;

  try {
    // 1. What is waiting: partition → end offset, for partitions where the group is behind
    const targets = await waitingPartitions(kafka, settings.topic, settings.groupId);
    if (targets.size > 0) {
      ({ received, inserted, failure } = await consume(kafka, settings, targets, deadline, stallMs));
    }
  } catch (err) {
    failure = err instanceof Error ? err.message : String(err);
  }

  const result: PullResult = { topic: settings.topic, received, inserted, durationMs: Date.now() - started };
  if (failure) result.error = failure;

  const { error } = await supabase.rpc("etl_stream_pull_finished", {
    p_dataset: FLIGHT_STATUS_DATASET,
    p_received: received,
    p_error: failure ?? null,
  });
  if (error) console.error("[kafka] could not record the pull:", error.message);

  if (failure) console.error(`[kafka] pull from ${settings.topic} failed after ${received} messages:`, failure);
  else console.info(`[kafka] pulled ${received} messages from ${settings.topic} (${inserted} new)`);
  return result;
}

/** Partitions with messages the group hasn't committed: partition → end offset (next offset Kafka will write). */
async function waitingPartitions(kafka: Kafka, topic: string, groupId: string): Promise<Map<number, bigint>> {
  const admin = kafka.admin();
  await admin.connect();
  try {
    const ends = await admin.fetchTopicOffsets(topic);
    const [committed] = await admin.fetchOffsets({ groupId, topics: [topic] });
    const done = new Map(committed?.partitions.map((p) => [p.partition, BigInt(p.offset)]) ?? []);
    const targets = new Map<number, bigint>();
    for (const p of ends) {
      const high = BigInt(p.high);
      const from = done.get(p.partition) ?? BigInt(-1); // -1: nothing committed yet, start at the beginning
      const low = BigInt(p.low);
      const start = from > low ? from : low;
      if (high > start) targets.set(p.partition, high);
    }
    return targets;
  } finally {
    await admin.disconnect().catch(() => {});
  }
}

async function consume(
  kafka: Kafka,
  settings: KafkaSettings,
  targets: Map<number, bigint>,
  deadline: number,
  stallMs: number,
): Promise<{ received: number; inserted: number; failure?: string }> {
  const supabase = getSupabaseAdmin();
  const consumer = kafka.consumer({
    groupId: settings.groupId,
    sessionTimeout: 30_000,
    rebalanceTimeout: 30_000,
    heartbeatInterval: 3_000,
    maxWaitTimeInMs: 1_000,
  });

  let received = 0;
  let inserted = 0;
  let failure: string | undefined;
  let stopping = false;
  let lastProgress = Date.now();
  const reached = new Map<number, bigint>(); // partition → next offset now in bronze

  const caughtUp = () => [...targets].every(([partition, high]) => (reached.get(partition) ?? BigInt(-1)) >= high);

  // Joining the group can take a few seconds; count the stall from there.
  consumer.on(consumer.events.GROUP_JOIN, () => {
    lastProgress = Date.now();
  });
  consumer.on(consumer.events.CRASH, (event) => {
    failure ??= `Consumer crashed: ${event.payload.error.message}`;
  });

  try {
    await consumer.connect();
    await consumer.subscribe({ topics: [settings.topic], fromBeginning: true });
    await consumer.run({
      autoCommit: false,
      eachBatchAutoResolve: false,
      eachBatch: async ({ batch, heartbeat, isRunning, isStale }) => {
        const messages = batch.messages;
        for (let i = 0; i < messages.length; i += INGEST_CHUNK) {
          if (stopping || failure || !isRunning() || isStale()) return; // uncommitted: read again next pull
          const chunk = messages.slice(i, i + INGEST_CHUNK);
          const { data, error } = await supabase.rpc("etl_ingest_flight_status", {
            p_topic: batch.topic,
            p_messages: chunk.map((m) => ({
              partition: batch.partition,
              offset: m.offset,
              key: m.key?.toString("utf8") ?? null,
              value: m.value?.toString("utf8") ?? null,
              timestamp: m.timestamp,
              headers: headersToJson(m.headers),
            })),
          });
          if (error) {
            failure = `Writing to bronze failed: ${error.message}`;
            return;
          }
          received += chunk.length;
          inserted += (data as { inserted: number }).inserted;

          const next = BigInt(chunk[chunk.length - 1].offset) + BigInt(1);
          reached.set(batch.partition, next);
          lastProgress = Date.now();
          try {
            await consumer.commitOffsets([{ topic: batch.topic, partition: batch.partition, offset: next.toString() }]);
          } catch (err) {
            // Bronze has the messages; the next pull re-reads and skips them.
            console.warn("[kafka] offset commit failed:", err instanceof Error ? err.message : err);
          }
          await heartbeat();
        }
      },
    });

    for (;;) {
      await sleep(200);
      if (failure || caughtUp()) break;
      const now = Date.now();
      if (now >= deadline) {
        // Not an error: the rest is read by the next pull.
        console.warn(`[kafka] time budget spent after ${received} messages; the rest waits for the next pull`);
        break;
      }
      if (now - lastProgress >= stallMs) {
        failure = `No progress for ${Math.round(stallMs / 1000)} s (${received} messages read)`;
        break;
      }
    }
  } catch (err) {
    failure ??= err instanceof Error ? err.message : String(err);
  } finally {
    stopping = true;
    await consumer.disconnect().catch((err) => console.warn("[kafka] disconnect failed:", err?.message ?? err));
  }
  return { received, inserted, failure };
}

/** How far bronze is behind the topic, per partition. Null when Kafka isn't configured. */
export async function getFlightStatusLag(): Promise<PartitionLag[] | null> {
  const settings = getKafkaSettings();
  if (!settings) return null;

  const admin = createKafka(settings).admin();
  await admin.connect();
  let offsets: { partition: number; high: string; low: string }[];
  try {
    offsets = await admin.fetchTopicOffsets(settings.topic);
  } finally {
    await admin.disconnect().catch(() => {});
  }

  const { data, error } = await getSupabaseAdmin().rpc("etl_stream_offsets", { p_topic: settings.topic });
  if (error) throw new Error(error.message);
  const inBronze = new Map((data as { partition: number; next_offset: number }[]).map((p) => [p.partition, p.next_offset]));

  return offsets
    .map((o) => {
      const high = Number(o.high);
      const low = Number(o.low);
      const next = Math.max(inBronze.get(o.partition) ?? 0, low);
      return { partition: o.partition, low, high, next, lag: Math.max(high - next, 0) };
    })
    .sort((a, b) => a.partition - b.partition);
}
