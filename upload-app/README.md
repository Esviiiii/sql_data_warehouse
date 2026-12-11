# KMDW Document Upload

Next.js app for uploading CSV, JSON, TXT, and XLSX files into Supabase Storage, where the ETL pipeline picks them up.

## How uploads work
1. Browser → `POST /api/uploads` — validates name/size/type, returns a signed upload URL (server uses the secret key).
2. Browser uploads each file **directly** to Supabase Storage bucket `raw-uploads` (up to 50 MB per file). Users can add more files while the uploaded files wait for submission.
3. **Ingest** → `POST /api/uploads/complete` verifies the uploaded files and registers them together in `public.file_uploads` (`status = 'uploaded'`). Only registered files are eligible for ETL.

## ETL: landing zone → bronze → silver → gold
After a batch is submitted, the worker ([src/lib/etl/worker.ts](src/lib/etl/worker.ts)) runs in the background (`after()`), and once a day via Vercel Cron as a safety net:

1. `etl_claim_upload()`: takes the oldest `uploaded` file (or one stuck in `processing` > 15 min; gives up after 3 attempts).
2. Downloads and parses it ([src/lib/etl/parse.ts](src/lib/etl/parse.ts)): CSV (auto delimiter), JSON / NDJSON, TXT, or XLSX. XLSX imports the first worksheet and uses its first nonempty row as column headings.
3. `etl_land_batch()`: writes one jsonb row per record to **`landing.raw_records`** in batches of 2000.
4. `etl_finish_upload()`: picks the bronze table from **`landing.dataset_routes`** (regex on the file name), matches file columns to bronze columns ignoring case/punctuation (`AirlineKey` → `airline_key`), casts to the column types and inserts, all in one transaction. `replace` routes delete the bronze table's rows first; `append` routes add to it.

   Every bronze row gets its lineage: `batch_id` (an `audit.load_batches` batch per upload), `source_file`, `source_row_no` (line in the file).

Resulting `file_uploads.status`: `processed` (in bronze), `landed` (no bronze route: stays in landing), or `failed` (see `error`).
Each load is logged in `landing.bronze_loads` with matched columns and ignored file columns.

Then, in the same worker run, the **refresh** cleans and publishes everything that reached bronze:

5. `etl_start_refresh()`: claims every upload with `pipeline_status = 'pending'` and opens an `audit.refresh_runs` row. One run at a time; a run whose worker stops responding for 15 min is failed and its uploads re-queued.
6. `etl_run_step()` once per step of **`landing.pipeline_steps`**, each in its own transaction:

   | seq | step | runs |
   |---|---|---|
   | 10 | `silver_airports` | `silver.load_airports()` |
   | 20 | `silver_airlines` | `silver.load_airlines()`, `quarantine.load_invalid_airlines()`, `silver.apply_airline_overrides()` |
   | 30 | `silver_flights` | `silver.load_flights()`, `quarantine.load_invalid_flights()` |
   | 40 | `silver_passengers` | `silver.load_passengers()`, `quarantine.load_invalid_passengers()` |
   | 50 | `silver_corporate_sales` | `silver.load_corporate_sales()`, `quarantine.load_invalid_corporate_sales()` |
   | 60 | `silver_travel_agency_sales` | `silver.load_travel_agency_sales()`, `quarantine.load_invalid_travel_agency_sales()` |
   | 70 | `silver_flight_status` | `silver.load_flight_status()`, `quarantine.load_invalid_flight_status()` (Kafka messages, see below) |
   | 90 | `gold_dimensions` | `gold.load_dimensions()` |
   | 93 | `gold_flight_status` | `gold.load_flight_status()` |
   | 95 | `gold_facts` | `gold.load_facts()` (also removes dimension rows no fact uses, so it runs last) |

   A run starts at the first step of the earliest dataset uploaded (a new flights file re-runs flights, both sales steps and gold, because sales validate against flights). If a step fails, the run stops: earlier steps stay applied and gold keeps its last good state.
7. `etl_finish_refresh()`: sets each upload's `pipeline_status` to `succeeded` / `failed`, and `rows_rejected` to how many of its rows validation currently sends to quarantine.

The upload page polls `GET /api/uploads/status?ids=…` (backed by `etl_upload_progress()`) and shows a progress log under each file: Uploaded → Staging → Bronze → Silver (each cleaning step) → Gold, with the time each stage finished, how long it took, row counts and how many of the file's rows were quarantined.

```sql
-- retry a failed upload
update public.file_uploads set status = 'uploaded' where id = '<id>';
-- retry a failed silver/gold refresh for an upload already in bronze
update public.file_uploads set pipeline_status = 'pending' where id = '<id>';
-- what the last refreshes did
select run_id, status, from_step, step_results, error from audit.refresh_runs order by run_id desc limit 5;
-- route a new kind of file
insert into landing.dataset_routes (dataset, file_pattern, target_table, load_mode)
values ('dim_date', '^dim[_ -]?date', 'dim_date', 'replace')
on conflict (dataset) do update set target_table = excluded.target_table;
```
Run the worker by hand: `curl -X POST -H "Authorization: Bearer $CRON_SECRET" https://<app>/api/etl/run`
(add `?full=1` to re-run every silver and gold step even with no upload waiting, e.g. after changing a cleaning rule).

## Kafka: flight-status stream → bronze → silver → gold
Flight-status messages arrive on the Confluent Cloud topic **`flight-status`** (3 partitions, keyed by `flight_id`), one JSON object per message:
`{"event_id": "FS-10301", "flight_id": "BA209", "flight_date": "2023-06-04", "status": "On Time", "delay_minutes": 0, "update_time": "2023-06-04T20:00:00Z"}`.
The **Kafka** tab accepts a flight-status CSV or XLSX up to 4 MB with one raw event per row in the first column. Set a strong server-side `KAFKA_UPLOAD_TOKEN` and use a Confluent API key with write access to the flight-status topic. Enter the upload key, choose the file, and select **Publish to Kafka**. Then select **Pull now** to ingest the events and refresh the warehouse, or let the scheduled pull pick them up. Each submission replays the file as new Kafka messages.

**Reset test stream** requires no login or upload key. Enable it on a non-production deployment by applying [the reset migration](supabase/migrations/20261211080459_reset_test_flight_status_stream.sql) to a test warehouse, setting both `CONFLUENT_FLIGHT_STATUS_TOPIC` and `KAFKA_TEST_RESET_TOPIC` to a dedicated topic such as `flight-status-test`, and granting the Kafka API principal permission to delete records on that topic. The button clears events present at confirmation from Kafka and the warehouse while retaining later events and audit history. A warehouse with imported events from another topic blocks the reset.

- **Producer:** [../scripts/kafka/produce_flight_status.py](../scripts/kafka/produce_flight_status.py) replays the professor's `KAFKA_messages_airport` sheet onto the topic (see [../docs/architecture/kafka-flight-status.md](../docs/architecture/kafka-flight-status.md)).
- **Consumer:** [src/lib/kafka/consumer.ts](src/lib/kafka/consumer.ts) runs at the start of every cron run (`/api/etl/run`) and when someone presses **Pull now** on the upload page (`POST /api/stream`). Serverless functions can't keep a consumer open, so each pull drains the topic and stops: it reads each partition's end offset, joins consumer group `kmdw-warehouse`, writes the messages to **`bronze.flight_status_events`** in chunks of 500 (`etl_ingest_flight_status()`, the raw message is kept as received, with topic, partition, offset and Kafka timestamp), and commits each chunk's offsets only after bronze has it. Bronze is unique on (topic, partition, offset), so a re-delivered message is skipped.
- **Refresh:** new messages mark the stream pending in **`landing.stream_state`**; `etl_start_refresh()` treats a pending stream like a pending upload and starts the run at `silver_flight_status`. Cleaning rules: [../docs/data-cleaning/flight-status-cleaning-rules.md](../docs/data-cleaning/flight-status-cleaning-rules.md).
- **Gold:** `gold.fact_flight_status` (one row per flight per day, latest status) and the views `gold.vw_flight_status`, `gold.vw_airline_punctuality`, `gold.vw_airport_punctuality`, `gold.vw_route_punctuality`.
- **Panel:** under the upload area, "Flight status stream" (`GET /api/stream`, backed by `etl_stream_status()`) shows lag per partition, layer counts, quarantine reasons, and the on-time / delayed / cancelled split in gold. Open **All messages** to browse the full Bronze message history with the processing outcome for each row (`GET /api/stream/messages`).

```sql
-- where the stream stands
select * from landing.stream_state;
-- re-run silver and gold for the stream without new messages
update landing.stream_state set pending = true where dataset = 'flight_status';
-- quarantined messages still open
select rejection_reason, count(*) from quarantine.flight_status_events where resolved_at is null group by 1;
```

## Setup
```bash
cp .env.example .env.local   # fill in the Supabase keys
npm install
npm run dev
```
In the Supabase SQL editor, apply in order:
1. [supabase/migrations/0001_raw_uploads.sql](supabase/migrations/0001_raw_uploads.sql): bucket + `file_uploads` table.
2. [supabase/migrations/0002_landing_zone_etl.sql](supabase/migrations/0002_landing_zone_etl.sql): `landing` schema + ETL functions (needs the bronze tables from `scripts/ddl_bronze_layer`).
3. [../scripts/gold_layer.sql](../scripts/gold_layer.sql): gold star schema, load procedures and reporting views, then a first load (needs the silver layer from `scripts/silver_data_quality_fixes.sql`).
4. [supabase/migrations/0003_pipeline_to_gold.sql](supabase/migrations/0003_pipeline_to_gold.sql): bronze lineage, pipeline steps and refresh functions.
5. [supabase/migrations/0004_progress_timestamps.sql](supabase/migrations/0004_progress_timestamps.sql): stage timestamps and `etl_upload_progress()` for the progress log.
6. [supabase/migrations/20261210181858_xlsx_uploads.sql](supabase/migrations/20261210181858_xlsx_uploads.sql): allow XLSX in the upload registry and the default `raw-uploads` bucket. For a custom bucket with an allowlist, add `application/vnd.openxmlformats-officedocument.spreadsheetml.sheet` to its allowed MIME types.
7. [../scripts/flight_status_layers.sql](../scripts/flight_status_layers.sql): Kafka flight-status bronze table, Silver validation and quarantine.
8. [../scripts/gold_layer.sql](../scripts/gold_layer.sql) again: adds `fact_flight_status` and its views, grows `dim_date` to the flight-status dates (safe to re-run).
9. [supabase/migrations/0005_kafka_flight_status.sql](supabase/migrations/0005_kafka_flight_status.sql): stream registry, consumer functions, the two flight-status pipeline steps, refresh functions that pick up pending streams, `etl_stream_status()`.
10. [supabase/migrations/20261211004039_flight_status_messages.sql](supabase/migrations/20261211004039_flight_status_messages.sql) adds the paginated query for **All messages**.

## Environment variables
| Name | Where |
|---|---|
| `NEXT_PUBLIC_SUPABASE_URL` | `https://riqxlyytrxzmuotkdtks.supabase.co` |
| `NEXT_PUBLIC_SUPABASE_PUBLISHABLE_KEY` | Supabase → Project Settings → API Keys (publishable / anon) |
| `SUPABASE_SECRET_KEY` | Supabase → Project Settings → API Keys (secret / service_role). Server only. |
| `CRON_SECRET` | Any long random string. Protects `/api/etl/run` (Vercel Cron sends it automatically). |
| `KAFKA_UPLOAD_TOKEN` | Server-only key entered in the Kafka tab. Use a long random string. |
| `CONFLUENT_REST_ENDPOINT` | Confluent Cloud → cluster → Cluster settings → REST endpoint (`https://pkc-….confluent.cloud:443`) |
| `CONFLUENT_CLUSTER_ID` | Same page (`lkc-…`). Used by the health check. |
| `CONFLUENT_API_KEY`, `CONFLUENT_API_SECRET` | A cluster API key. Works for the REST API (health check) and the Kafka protocol (consumer). |
| `CONFLUENT_BOOTSTRAP_SERVERS` | Optional. Defaults to the REST endpoint's host on port 9092. |
| `CONFLUENT_FLIGHT_STATUS_TOPIC` | Optional, default `flight-status`. |
| `CONFLUENT_CONSUMER_GROUP` | Optional, default `kmdw-warehouse`. Use another group to re-read the topic from the start. |
