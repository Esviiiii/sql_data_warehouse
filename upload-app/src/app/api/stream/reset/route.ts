import { createKafka, getResettableKafkaSettings } from "@/lib/kafka/config";
import { getSupabaseAdmin } from "@/lib/supabase-server";

export const maxDuration = 300;

export async function POST(request: Request) {
  const settings = getResettableKafkaSettings();
  if (!settings) {
    return Response.json({ error: "Reset is available only for a configured test stream." }, { status: 403 });
  }
  const confirmation = request.headers.get("content-type")?.split(";")[0] === "application/json"
    ? await request.json().catch(() => null)
    : null;
  if (confirmation?.topic !== settings.topic) {
    return Response.json({ error: "Confirm the test topic before resetting it." }, { status: 400 });
  }

  const supabase = getSupabaseAdmin();
  const resetWarehouse = (offsets: { partition: number; next_offset: string }[] | null) =>
    supabase.rpc("etl_reset_test_flight_status", { p_topic: settings.topic, p_offsets: offsets });
  const { error: preflight } = await resetWarehouse(null);
  if (preflight) {
    console.error("Test stream reset preflight failed:", preflight);
    const unavailable = preflight.code === "PGRST202";
    return Response.json({
      error: unavailable ? "Apply the test stream reset migration first." : preflight.message,
    }, { status: unavailable ? 503 : 409 });
  }

  const admin = createKafka(settings).admin();
  let deleteRequested = false;
  let brokerCleared = false;
  try {
    await admin.connect();
    const offsets = await admin.fetchTopicOffsets(settings.topic);
    if (!offsets.length) throw new Error("Kafka returned no partitions for the test topic.");

    // Snapshot the end offsets so messages published later are kept.
    const partitions = offsets.filter(({ high, low }) => BigInt(high) > BigInt(low))
      .map(({ partition, high }) => ({ partition, offset: high }));
    if (partitions.length) {
      deleteRequested = true;
      await admin.deleteTopicRecords({ topic: settings.topic, partitions });
    }
    brokerCleared = true;

    const { data, error } = await resetWarehouse(
      offsets.map(({ partition, high }) => ({ partition, next_offset: high })),
    );
    if (error) throw error;
    return Response.json({ deleted: data.deleted });
  } catch (err) {
    console.error("Test stream reset failed", { topic: settings.topic, error: err });
    const error = brokerCleared
      ? "Kafka is cleared through the selected offsets. Warehouse cleanup failed. Wait for any refresh to finish and try the reset again."
      : deleteRequested
        ? "Kafka could not confirm the reset. Some partitions may have been cleared. Check the topic and try again."
        : "Could not read the test topic. No reset was requested from Kafka.";
    return Response.json({ error }, { status: 502 });
  } finally {
    await admin.disconnect().catch((err) => console.error("Kafka reset disconnect failed", err));
  }
}
