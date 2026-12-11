import "server-only";
import { Kafka, logLevel } from "kafkajs";

export interface KafkaSettings {
  brokers: string[];
  username: string;
  password: string;
  topic: string;
  groupId: string;
}

/** Topic carrying the flight-status messages, and the dataset it feeds (landing.stream_state). */
export const FLIGHT_STATUS_TOPIC = process.env.CONFLUENT_FLIGHT_STATUS_TOPIC || "flight-status";
export const FLIGHT_STATUS_DATASET = "flight_status";

/** Public reset is opt-in and only targets a dedicated topic outside Vercel production. */
export function getResettableKafkaSettings(): KafkaSettings | null {
  const settings = getKafkaSettings();
  if (
    process.env.VERCEL_ENV === "production" ||
    !settings ||
    settings.topic !== process.env.KAFKA_TEST_RESET_TOPIC ||
    !/^flight-status-test(?:[._-][a-zA-Z0-9._-]+)?$/.test(settings.topic)
  ) return null;
  return settings;
}

/**
 * Confluent Cloud settings, or null when Kafka isn't configured.
 * A cluster API key works for both the REST API (health check) and the Kafka protocol (consumer).
 * CONFLUENT_BOOTSTRAP_SERVERS defaults to the REST endpoint's host on port 9092, which is where
 * Confluent Cloud serves Kafka for the same cluster.
 */
export function getKafkaSettings(): KafkaSettings | null {
  const username = process.env.CONFLUENT_API_KEY;
  const password = process.env.CONFLUENT_API_SECRET;
  let bootstrap = process.env.CONFLUENT_BOOTSTRAP_SERVERS;
  if (!bootstrap && process.env.CONFLUENT_REST_ENDPOINT) {
    try {
      bootstrap = `${new URL(process.env.CONFLUENT_REST_ENDPOINT).hostname}:9092`;
    } catch {
      bootstrap = undefined;
    }
  }
  if (!bootstrap || !username || !password) return null;
  return {
    brokers: bootstrap.split(",").map((b) => b.trim()).filter(Boolean),
    username,
    password,
    topic: FLIGHT_STATUS_TOPIC,
    groupId: process.env.CONFLUENT_CONSUMER_GROUP || "kmdw-warehouse",
  };
}

export function createKafka(settings: KafkaSettings): Kafka {
  return new Kafka({
    clientId: "kmdw-warehouse",
    brokers: settings.brokers,
    ssl: true,
    sasl: { mechanism: "plain", username: settings.username, password: settings.password },
    connectionTimeout: 10_000,
    requestTimeout: 25_000,
    retry: { retries: 3 },
    logLevel: logLevel.WARN,
  });
}
