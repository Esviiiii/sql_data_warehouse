# Flight Status (Kafka) Data Cleaning and Quarantine Documentation

## 1. Overview

This document describes the cleaning, validation, loading, and quarantine process for the flight-status messages that reach the Airline Data Warehouse through Apache Kafka (Confluent Cloud).

The process follows the Medallion Architecture:

- **Bronze:** Preserves every Kafka message exactly as received, with its topic, partition and offset.
- **Silver:** Stores one cleaned and validated record per status event.
- **Quarantine:** Stores messages that fail validation, with the reason.
- **Gold:** Stores one row per flight per day with its latest status (`gold.fact_flight_status`).

SQL: [scripts/flight_status_layers.sql](../../scripts/flight_status_layers.sql) (bronze, silver, quarantine) and [scripts/gold_layer.sql](../../scripts/gold_layer.sql) (gold).

## 2. Source and Target Tables

| Layer | Table | Purpose |
|---|---|---|
| Kafka | topic `flight-status` | Flight-status messages, keyed by `flight_id` |
| Bronze | `bronze.flight_status_events` | One row per Kafka message, value kept as received |
| Silver | `silver.flight_status_events_clean` | Cleaned and validated events, one per `event_id` |
| Silver | `silver.flights_clean` | Flight reference data |
| Quarantine | `quarantine.flight_status_events` | Rejected messages |
| Gold | `gold.fact_flight_status` | Latest status per flight and day |

### Source Format

The source is the `KAFKA_messages_airport` sheet: one JSON object per row, replayed onto the topic by [scripts/kafka/produce_flight_status.py](../../scripts/kafka/produce_flight_status.py).

```json
{"event_id": "FS-10301", "flight_id": "BA209", "flight_date": "2023-06-04",
 "status": "On Time", "delay_minutes": 0, "update_time": "2023-06-04T20:00:00Z"}
```

| Field | Meaning |
|---|---|
| `event_id` | Identifier of the status update |
| `flight_id` | Flight number; matches `flight_key` in the flights data |
| `flight_date` | Day the flight operates |
| `status` | `On Time`, `Delayed` or `Cancelled` |
| `delay_minutes` | Minutes late |
| `update_time` | When the status was reported (UTC) |

### Bronze Columns

| Column | Content |
|---|---|
| `kafka_topic`, `kafka_partition`, `kafka_offset` | Where the message sits in Kafka; unique together |
| `message_key` | The producer's key (`flight_id`) |
| `message_value` | The message text as received, not parsed |
| `kafka_timestamp` | When the message was produced |
| `headers` | Kafka headers (the producer sets `source` to the file name) |
| `batch_id` | `audit.load_batches` batch: one per consumer write |
| `ingested_at` | When the message reached bronze |

Keeping the raw text means a malformed message still reaches bronze and can be quarantined with a reason instead of being lost in the consumer.

## 3. Source Data Profile

Profile of the 970 messages in `KAFKA_messages_airport`:

| Check | Result |
|---|---:|
| Messages | 970 |
| Valid JSON objects | 970 |
| Messages with all six fields | 970 |
| Distinct `event_id` | 970 |
| Distinct flights | 390 |
| Flights not in `silver.flights_clean` | 1 (`AF023`, 2 messages) |
| Duplicate flight + date | 0 |
| `On Time` / `Delayed` / `Cancelled` | 643 / 296 / 31 |
| `Delayed` with 0 minutes | 0 |
| `On Time` with a delay | 0 |
| `Cancelled` with a delay | 13 (245 to 300 minutes) |
| Flight dates | 2023-01-05 to 2026-02-08 |
| `update_time` on a different day from `flight_date` | 0 |

`AF023` itself is in `quarantine.flights` (origin airport not found), so its status messages can't be linked to a flight.

## 4. Cleaning Rules

`silver.validate_flight_status()` parses every bronze message and applies these rules:

1. Parse the message as JSON. Casts that can fail (`silver.try_jsonb`, `try_date`, `try_timestamptz`, `try_int`) return NULL instead of stopping the load, so one bad message can't block the others.
2. Trim every field. Convert `event_id` and `flight_id` to uppercase.
3. Standardise `status`, ignoring case, spaces and punctuation: `on time`, `On-Time`, `ONTIME` → `On Time`; `delayed` → `Delayed`; `cancelled`, `canceled` → `Cancelled`.
4. Read `delay_minutes` as a whole number (`30` and `30.0` are accepted).
5. Read `update_time` as an ISO 8601 timestamp with a time zone (`Z` or `+02:00`). A timestamp without a zone is rejected rather than guessed.
6. **Cancelled flights carry no delay:** `delay_minutes` is set to NULL for a cancellation, and the value as sent is kept in `reported_delay_minutes`. In the source, 13 cancellations report 245 to 300 minutes. Counting them as delays would inflate average delay, and a cancelled flight has no arrival to be late for.
7. **Exact duplicates collapse:** the same event sent twice (a replayed file, or a producer retry) becomes one Silver row. Only the first copy, by arrival order, is kept.
8. **Several updates for one flight and day are all kept** in Silver. Gold uses the latest one by `update_time` (section 7).

## 5. Validation Rules

A message goes to quarantine when any of these apply. Several reasons are joined with `; `.

| Rule | Rejection reason |
|---|---|
| Message value is empty | `Empty message` |
| Value is not JSON | `Message is not valid JSON` |
| Value is JSON but not an object | `Message is not a JSON object` |
| No `event_id` | `Missing event id` |
| No `flight_id` | `Missing flight id` |
| `flight_id` not in `silver.flights_clean` | `Flight not found` |
| No `flight_date` | `Missing flight date` |
| `flight_date` is not a real `YYYY-MM-DD` date | `Invalid flight date` |
| No `status` | `Missing status` |
| `status` is not one of the three values | `Unknown status` |
| No `delay_minutes` (except a cancellation) | `Missing delay minutes` |
| `delay_minutes` is not a whole number | `Invalid delay minutes` |
| `delay_minutes` below 0 | `Negative delay minutes` |
| `Delayed` with 0 minutes | `Delayed without delay minutes` |
| `On Time` with more than 0 minutes | `On Time with delay minutes` |
| No `update_time` | `Missing update time` |
| `update_time` is not a timestamp with a time zone | `Invalid update time` |
| The same `event_id` arrives with different values | `Duplicate event id with conflicting values` (every copy) |

`Flight not found` follows the sales rule: a sale whose flight isn't in Silver is quarantined, and so is a status update.

## 6. Load and Quarantine Procedures

Same pattern as the other datasets:

```sql
CALL silver.load_flight_status();             -- upsert valid events (only changed rows are updated)
CALL quarantine.load_invalid_flight_status(); -- insert new rejections, close fixed ones, remove now-invalid events from Silver
```

- A quarantine row is identified by its Kafka position (topic, partition, offset) and reason; a message already open for the same reason isn't inserted again.
- `resolved_at` is set when validation no longer rejects the message for that reason. Example: a new flights file adds `AF023`, and its two messages close in quarantine and move to Silver on the next refresh.
- An event leaves Silver when it becomes invalid later. Example: a new flights file quarantines `BA209`, and its events leave Silver and the Gold fact.

The upload app runs both procedures as pipeline step `silver_flight_status` whenever new messages arrive, and in any refresh that starts at or before it (e.g. after a new flights file).

## 7. Gold

`gold.load_flight_status()` builds `gold.fact_flight_status`: one row per flight per day.

| Column | Rule |
|---|---|
| `status`, `delay_minutes` | From the latest update for that flight and day (by `update_time`, then Kafka offset) |
| `delay_band` | `On time`, `1-15 min`, `16-30 min`, `31-60 min`, `Over 60 min`, `Cancelled` |
| `is_on_time`, `is_delayed`, `is_cancelled` | Flags for counting |
| `status_updates` | How many updates were received for that flight and day |
| `first_update_at`, `last_update_at`, `last_event_id` | When the updates arrived and which one won |
| `flight_sk`, `airline_sk`, `origin_airport_sk`, `destination_airport_sk`, `date_key` | Shared dimensions with `fact_ticket_sales` |

`gold.dim_date` now covers whole calendar years from the earliest to the latest date in sales or flight status (2023 to 2026).

Reporting views:

| View | Grain |
|---|---|
| `gold.vw_flight_status` | One wide row per flight and day |
| `gold.vw_airline_punctuality` | Airline and month |
| `gold.vw_airport_punctuality` | Airport, month and direction (departures, arrivals) |
| `gold.vw_route_punctuality` | Route |

Measures in the punctuality views:

- `on_time_pct`: on-time flights ÷ all flights. A cancellation counts against it.
- `cancellation_pct`: cancelled flights ÷ all flights.
- `avg_delay_minutes`: average delay of the delayed flights only.
- `avg_delay_all`: average delay of the flights that operated, with on-time flights counted as 0.

## 8. Expected Results

With the source file replayed once and the current flights data:

| Result | Count |
|---|---:|
| Messages in bronze | 970 |
| Events in Silver | 968 |
| Open quarantine rows | 2 (`AF023`, `Flight not found`) |
| Cancellations with the delay set to NULL | 13 |
| Gold flight-days | 968 |
| On time / Delayed / Cancelled | 641 / 296 / 31 |
| Average delay of delayed flights | 40.9 min (10 to 235) |

Replaying the file a second time adds 970 rows to bronze (new offsets) and changes nothing in Silver or Gold, because every message is an exact duplicate.

## 9. Validation Queries

```sql
-- Messages in each layer
SELECT
    (SELECT count(*) FROM bronze.flight_status_events)                                   AS bronze,
    (SELECT count(*) FROM silver.flight_status_events_clean)                             AS silver,
    (SELECT count(*) FROM quarantine.flight_status_events WHERE resolved_at IS NULL)     AS quarantined,
    (SELECT count(*) FROM gold.fact_flight_status)                                       AS gold_flight_days;

-- Open quarantine by reason
SELECT rejection_reason, count(*)
FROM quarantine.flight_status_events
WHERE resolved_at IS NULL
GROUP BY rejection_reason
ORDER BY count(*) DESC;

-- Cancellations whose reported delay was dropped
SELECT event_id, flight_key, flight_date, reported_delay_minutes
FROM silver.flight_status_events_clean
WHERE status = 'Cancelled' AND reported_delay_minutes > 0;

-- Flight-days with more than one update
SELECT flight_key, date_key, status_updates, last_event_id
FROM gold.fact_flight_status
WHERE status_updates > 1;

-- Bronze messages not accounted for (expect 0 rows: each is in Silver, quarantined, or a duplicate of a Silver event)
SELECT b.kafka_partition, b.kafka_offset
FROM bronze.flight_status_events b
WHERE NOT EXISTS (SELECT 1 FROM silver.flight_status_events_clean c
                  WHERE c.event_id = upper(btrim(silver.try_jsonb(b.message_value) ->> 'event_id')))
  AND NOT EXISTS (SELECT 1 FROM quarantine.flight_status_events q
                  WHERE q.resolved_at IS NULL AND q.kafka_topic = b.kafka_topic
                    AND q.kafka_partition = b.kafka_partition AND q.kafka_offset = b.kafka_offset);
```
