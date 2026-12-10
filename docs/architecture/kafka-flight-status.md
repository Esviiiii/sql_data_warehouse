# Kafka Flight-Status Integration

## 1. Purpose

Flight-status updates (on time, delayed, cancelled) reach the warehouse as a stream of Kafka messages on Confluent Cloud, not as uploaded files. This document covers the stream's setup, how messages move from the topic to Gold, and how to run and check it.

Cleaning and validation rules: [flight-status-cleaning-rules.md](../data-cleaning/flight-status-cleaning-rules.md).

## 2. Data Flow

```
KAFKA_messages_airport (sheet)
    │  scripts/kafka/produce_flight_status.py        one message per row, key = flight_id
    ▼
Confluent Cloud topic  flight-status                 3 partitions, retained indefinitely
    │  upload-app consumer (src/lib/kafka/consumer.ts), group kmdw-warehouse
    │  runs at each cron run (/api/etl/run) and on "Pull now" (POST /api/stream)
    ▼
bronze.flight_status_events                          raw message + topic/partition/offset
    │  refresh step silver_flight_status
    ▼
silver.flight_status_events_clean  +  quarantine.flight_status_events
    │  refresh steps gold_dimensions, gold_flight_status
    ▼
gold.fact_flight_status  →  vw_flight_status, vw_airline_punctuality,
                            vw_airport_punctuality, vw_route_punctuality
```

## 3. Design Decisions

| Decision | Reason |
|---|---|
| Consumer in the upload app rather than a managed sink connector | Confluent's PostgreSQL sink needs schema'd messages (Schema Registry). These messages are plain JSON, and Bronze should keep each message exactly as received, including malformed ones, so Silver can quarantine them with a reason. |
| Each pull drains the topic and stops | The app runs on Vercel serverless functions, which can't keep a consumer connected. A pull reads each partition's end offset first, consumes up to it, then disconnects. When nothing is waiting it returns without joining the consumer group. |
| Offsets committed after the Bronze write; Bronze unique on (topic, partition, offset) | At-least-once delivery without duplicates: a message read again after a crash is skipped by Bronze. |
| Messages keyed by `flight_id` | Every update for a flight lands on the same partition, in order. |
| A pending stream starts a refresh like a pending upload | One refresh queue and one run at a time for uploads and the stream (`landing.stream_state`, `etl_start_refresh()`). |
| Gold grain: one row per flight per day, latest update wins | Punctuality is measured per flight operation; the full history stays in Silver. |
| Topic retention: indefinite | The topic can be replayed from the start into a fresh warehouse (use a new consumer group). |

## 4. Setup

### 4.1 Confluent Cloud

The topic already exists on the project cluster:

| Setting | Value |
|---|---|
| Topic | `flight-status` |
| Partitions | 3 |
| `retention.ms` | `-1` (indefinite) |
| Consumer group | `kmdw-warehouse` (created on first pull) |

The cluster API key in `upload-app/.env.local` (and in Vercel's environment variables) is used for both the REST API (health check) and the Kafka protocol (producer and consumer). The bootstrap server is the REST endpoint's host on port 9092; set `CONFLUENT_BOOTSTRAP_SERVERS` only if that ever differs.

To recreate the topic on another cluster: Confluent Cloud → cluster → Topics → Add topic → `flight-status`, 3 partitions, then Advanced settings → Retention time → Infinite.

### 4.2 Database

Apply in the Supabase SQL editor, after the existing scripts:

1. `scripts/flight_status_layers.sql`
2. `scripts/gold_layer.sql` (re-run: adds the flight-status fact and views; safe to run again)
3. `upload-app/supabase/migrations/0005_kafka_flight_status.sql`

### 4.3 Vercel

Add the `CONFLUENT_*` variables from `upload-app/.env.example` to the project's environment variables and redeploy.

## 5. Running It

### 5.1 Send the messages

```bash
pip install -r scripts/kafka/requirements.txt

# Check the file without sending anything
python scripts/kafka/produce_flight_status.py KAFKA_messages_airport.csv --dry-run

# Send all 970 messages (about 5 seconds)
python scripts/kafka/produce_flight_status.py KAFKA_messages_airport.csv

# Live demo: 2 messages a second, first 40 only
python scripts/kafka/produce_flight_status.py KAFKA_messages_airport.csv --rate 2 --limit 40
```

The producer reads the sheet exported as CSV (File → Download → CSV) or XLSX, or NDJSON. It takes its settings from `upload-app/.env.local` by default (`--env-file` to change).

### 5.2 Bring them into the warehouse

- **On demand:** press **Pull now** in the "Flight status stream" panel on the upload page. The pull and the Silver/Gold refresh finish in the same request, and the panel shows the result.
- **Scheduled:** the daily Vercel Cron call to `/api/etl/run` pulls first, then refreshes.
- **Manually:** `curl -X POST -H "Authorization: Bearer $CRON_SECRET" https://<app>/api/etl/run`

For pulls more often than once a day (Vercel's Hobby plan allows one cron a day), Supabase can call the endpoint itself with `pg_cron` and `pg_net`, with the cron secret stored in Vault:

```sql
-- once: store the secret
select vault.create_secret('<CRON_SECRET>', 'cron_secret');

-- every 5 minutes
select cron.schedule('kafka-flight-status-pull', '*/5 * * * *', $$
  select net.http_post(
    url     := 'https://<app>/api/etl/run',
    headers := jsonb_build_object('Authorization',
                 'Bearer ' || (select decrypted_secret from vault.decrypted_secrets where name = 'cron_secret')),
    timeout_milliseconds := 5000)
$$);
```

### 5.3 Check it

The panel shows, per layer: lag per partition, messages in Bronze, events in Silver and open quarantine (with reasons), the on-time / delayed / cancelled split in Gold, and the latest messages with what became of each.

```sql
select * from landing.stream_state;                                 -- pending, totals, last pull and its error
select run_id, trigger, status, streams, error
  from audit.refresh_runs order by run_id desc limit 5;              -- refreshes, trigger = 'stream' for stream-only runs
select * from gold.vw_airline_punctuality order by year_month, airline_key;
```

## 6. Operations

| Situation | What to do |
|---|---|
| A pull failed (`last_pull_error`) | Fix the cause and press **Pull now**. Nothing is lost: uncommitted messages are read again. |
| A refresh failed after a pull | Fix the cause, then `update landing.stream_state set pending = true where dataset = 'flight_status';` and pull or run the worker. |
| A cleaning rule changed | Same `pending = true` update: Silver re-reads all of Bronze. |
| Rebuild Bronze from the topic | Truncate `bronze.flight_status_events` and set `CONFLUENT_CONSUMER_GROUP` to a new group name; the next pull reads the topic from the beginning. |
| Replay the file | Run the producer again. Bronze gets new rows (new offsets); Silver and Gold don't change, because the events are exact duplicates. |
