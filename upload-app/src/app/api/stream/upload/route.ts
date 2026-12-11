import { createHash, timingSafeEqual } from "node:crypto";
import { createKafka, getKafkaSettings } from "@/lib/kafka/config";
import { readReplayBatches } from "@/lib/kafka/replay";
import { isKafkaUploadFile, MAX_KAFKA_UPLOAD_BYTES } from "@/lib/kafka/upload-config";

export const maxDuration = 300;

export async function POST(request: Request) {
  const token = process.env.KAFKA_UPLOAD_TOKEN;
  const settings = getKafkaSettings();
  if (!token || !settings) {
    return Response.json({ error: "Kafka publishing is unavailable. Configure Kafka and KAFKA_UPLOAD_TOKEN on the server." }, { status: 503 });
  }

  const digest = (value: string) => createHash("sha256").update(value).digest();
  if (!timingSafeEqual(digest(request.headers.get("authorization") ?? ""), digest(`Bearer ${token}`))) {
    return Response.json({ error: "Enter a valid Kafka upload key." }, { status: 401 });
  }

  if (Number(request.headers.get("content-length")) > MAX_KAFKA_UPLOAD_BYTES + 16 * 1024) {
    return Response.json({ error: "Choose a file up to 4 MB." }, { status: 413 });
  }
  const form = await request.formData().catch(() => null);
  const file = form?.get("file");
  if (!(file instanceof File) || file.name.length > 255 || !isKafkaUploadFile(file.name) || !file.size) {
    return Response.json({ error: "Choose a non-empty flight-status CSV or XLSX file." }, { status: 400 });
  }
  if (file.size > MAX_KAFKA_UPLOAD_BYTES) {
    return Response.json({ error: "Choose a file up to 4 MB." }, { status: 413 });
  }

  let replay: Awaited<ReturnType<typeof readReplayBatches>>;
  try {
    replay = await readReplayBatches(file);
  } catch (err) {
    return Response.json({ error: err instanceof Error ? err.message : "Could not read the file." }, { status: 400 });
  }

  const producer = createKafka(settings).producer({
    allowAutoTopicCreation: false,
    idempotent: true,
    maxInFlightRequests: 1,
    retry: { retries: 3 },
  });
  let published = 0;
  let sending = false;
  try {
    await producer.connect();
    sending = true;
    for (const batch of replay.batches) {
      await producer.send({
        topic: settings.topic,
        acks: -1,
        messages: batch.map((message) => ({ ...message, headers: { source: file.name } })),
      });
      published += batch.length;
    }
    return Response.json({ published, topic: settings.topic });
  } catch (err) {
    console.error("Kafka upload publish failed", { published, total: replay.count, error: err });
    return Response.json({
      error: sending
        ? `Kafka confirmed ${published} of ${replay.count} events. The last batch may have been partially published. Check the stream before replaying.`
        : "Could not connect to Kafka. No events were sent.",
    }, { status: 502 });
  } finally {
    await producer.disconnect().catch((err) => console.error("Kafka upload disconnect failed", err));
  }
}
