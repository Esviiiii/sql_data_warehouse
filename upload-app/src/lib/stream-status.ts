/**
 * Shape of GET /api/stream, shared by the route and the stream panel.
 * No server-only imports, so the client can import the types.
 */

export interface PartitionLag {
  partition: number;
  /** First retained Kafka offset */
  low: number;
  /** Next offset Kafka will write */
  high: number;
  /** Next offset bronze is missing */
  next: number;
  lag: number;
}

export interface RecentMessage {
  event_seq: number;
  partition: number;
  offset: number;
  key: string | null;
  produced_at: string | null;
  ingested_at: string;
  event_id: string | null;
  /** Cleaned value, or the raw value for a quarantined message */
  status: string | null;
  delay_minutes: string | number | null;
  flight_key: string | null;
  flight_date: string | null;
  rejection_reason: string | null;
  /** clean: in silver · quarantined · duplicate: an event already in silver · pending: not refreshed yet */
  outcome: "clean" | "quarantined" | "duplicate" | "pending";
}

export interface FlightStatusMessage extends Omit<RecentMessage, "event_seq" | "offset" | "produced_at" | "ingested_at"> {
  event_seq: string;
  offset: string;
}

export interface FlightStatusMessagesPage {
  messages: FlightStatusMessage[];
  nextCursor: string | null;
}

/** public.etl_stream_status() */
export interface StreamState {
  dataset: string;
  topic: string;
  pending: boolean;
  messages_total: number;
  last_ingest_at: string | null;
  last_message_at: string | null;
  last_pull_at: string | null;
  last_pull_received: number | null;
  last_pull_error: string | null;
  bronze_messages: number;
  silver_events: number;
  quarantined_open: number;
  quarantine_reasons: { reason: string; count: number }[];
  gold: {
    flights: number;
    on_time: number;
    delayed: number;
    cancelled: number;
    avg_delay_minutes: number | null;
  };
  last_run: {
    id: number;
    status: "RUNNING" | "SUCCEEDED" | "FAILED";
    started_at: string;
    finished_at: string | null;
    error: string | null;
  } | null;
  recent: RecentMessage[];
}

export interface StreamStatus {
  /** CONFLUENT_* credentials are set */
  configured: boolean;
  resetTopic: string | null;
  /** null until 0005_kafka_flight_status.sql has been applied */
  state: StreamState | null;
  /** null when Kafka isn't configured or the offsets couldn't be read */
  lag: PartitionLag[] | null;
  lagError?: string;
}
