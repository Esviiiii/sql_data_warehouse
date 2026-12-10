-- =====================================================
-- FLIGHT STATUS (Kafka): bronze -> silver + quarantine
--
--   Confluent topic 'flight-status'
--        |  upload-app consumer (src/lib/kafka/consumer.ts) -> public.etl_ingest_flight_status()
--        v
--   bronze.flight_status_events          one row per Kafka message, value kept exactly as received
--        |  CALL silver.load_flight_status();  CALL quarantine.load_invalid_flight_status();
--        v
--   silver.flight_status_events_clean    one row per valid event_id
--   quarantine.flight_status_events      rejected messages, with the reason
--
-- Message format (one JSON object per message, keyed by flight_id):
--   {"event_id": "FS-10301", "flight_id": "BA209", "flight_date": "2023-06-04",
--    "status": "On Time", "delay_minutes": 0, "update_time": "2023-06-04T20:00:00Z"}
--
-- Cleaning rules: docs/data-cleaning/flight-status-cleaning-rules.md
--
-- Delivery is at least once (offsets are committed after the insert), so the same message can
-- arrive twice; (kafka_topic, kafka_partition, kafka_offset) is unique, which drops the repeat.
-- A message produced twice (a replayed file) gets new offsets: both rows stay in bronze and
-- the exact duplicate collapses to one event in Silver.
--
-- Run after silver_data_quality_fixes.sql (needs silver.flights_clean and audit.load_batches)
-- and before gold_layer.sql.
-- =====================================================

BEGIN;

CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS quarantine;


-- =====================================================
-- Bronze
-- =====================================================
CREATE TABLE IF NOT EXISTS bronze.flight_status_events (
    event_seq        bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,  -- arrival order
    kafka_topic      text        NOT NULL,
    kafka_partition  integer     NOT NULL,
    kafka_offset     bigint      NOT NULL,
    message_key      text,                    -- flight_id, as set by the producer
    message_value    text,                    -- raw message; NULL = empty message (tombstone)
    kafka_timestamp  timestamptz,             -- when the message was produced
    headers          jsonb,
    batch_id         bigint,                  -- audit.load_batches: one batch per consumer write
    ingested_at      timestamptz NOT NULL DEFAULT now(),
    UNIQUE (kafka_topic, kafka_partition, kafka_offset)
);
ALTER TABLE bronze.flight_status_events ENABLE ROW LEVEL SECURITY;


-- =====================================================
-- Helpers: casts that return NULL instead of failing on a bad value
-- =====================================================
CREATE OR REPLACE FUNCTION silver.try_jsonb(p_text text)
RETURNS jsonb
LANGUAGE plpgsql
IMMUTABLE
AS $function$
BEGIN
    RETURN p_text::jsonb;
EXCEPTION WHEN others THEN
    RETURN NULL;
END;
$function$;

CREATE OR REPLACE FUNCTION silver.try_date(p_text text)
RETURNS date
LANGUAGE plpgsql
IMMUTABLE
AS $function$
BEGIN
    IF p_text !~ '^\d{4}-\d{2}-\d{2}$' THEN
        RETURN NULL;
    END IF;
    RETURN p_text::date;
EXCEPTION WHEN others THEN
    RETURN NULL;
END;
$function$;

-- ISO 8601 with a time zone ('2023-06-04T20:00:00Z'); a value without one is rejected
-- rather than read in the session's time zone.
CREATE OR REPLACE FUNCTION silver.try_timestamptz(p_text text)
RETURNS timestamptz
LANGUAGE plpgsql
IMMUTABLE
AS $function$
BEGIN
    IF p_text !~ '^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(:\d{2}(\.\d+)?)?(Z|[+-]\d{2}(:?\d{2})?)$' THEN
        RETURN NULL;
    END IF;
    RETURN p_text::timestamptz;
EXCEPTION WHEN others THEN
    RETURN NULL;
END;
$function$;

-- Whole numbers only; '30' and '30.0' are accepted, '30.5' and 'abc' are not.
CREATE OR REPLACE FUNCTION silver.try_int(p_text text)
RETURNS integer
LANGUAGE plpgsql
IMMUTABLE
AS $function$
BEGIN
    IF p_text !~ '^-?\d+(\.0+)?$' THEN
        RETURN NULL;
    END IF;
    RETURN p_text::numeric::integer;
EXCEPTION WHEN others THEN
    RETURN NULL;
END;
$function$;


-- =====================================================
-- Silver and quarantine tables
-- =====================================================
CREATE TABLE IF NOT EXISTS silver.flight_status_events_clean (
    event_id                text        PRIMARY KEY,        -- 'FS-10301'
    flight_key              text        NOT NULL,           -- silver.flights_clean.flight_key
    flight_date             date        NOT NULL,
    status                  text        NOT NULL CHECK (status IN ('On Time', 'Delayed', 'Cancelled')),
    delay_minutes           integer     CHECK (delay_minutes >= 0),  -- NULL when Cancelled
    reported_delay_minutes  integer,                        -- as sent, before the Cancelled rule
    update_time             timestamptz NOT NULL,
    -- Lineage: the Kafka message the event came from
    kafka_topic             text        NOT NULL,
    kafka_partition         integer     NOT NULL,
    kafka_offset            bigint      NOT NULL,
    batch_id                bigint,
    loaded_at               timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS flight_status_events_clean_flight_idx
    ON silver.flight_status_events_clean (flight_key, flight_date);
ALTER TABLE silver.flight_status_events_clean ENABLE ROW LEVEL SECURITY;

CREATE TABLE IF NOT EXISTS quarantine.flight_status_events (
    quarantine_id    bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id         text,
    flight_key       text,
    flight_date      text,                    -- raw values: they may be what failed
    status           text,
    delay_minutes    text,
    update_time      text,
    message_value    text,                    -- the whole message as received
    rejection_reason text        NOT NULL,
    kafka_topic      text        NOT NULL,
    kafka_partition  integer     NOT NULL,
    kafka_offset     bigint      NOT NULL,
    batch_id         bigint,
    quarantined_at   timestamptz NOT NULL DEFAULT now(),
    resolved_at      timestamptz              -- set when validation no longer rejects the message
);
CREATE INDEX IF NOT EXISTS flight_status_events_q_open_idx
    ON quarantine.flight_status_events (kafka_topic, kafka_partition, kafka_offset)
    WHERE resolved_at IS NULL;
ALTER TABLE quarantine.flight_status_events ENABLE ROW LEVEL SECURITY;


-- =====================================================
-- Validation: every bronze message, parsed, with its rejection reason (NULL = valid)
-- =====================================================
DROP FUNCTION IF EXISTS silver.get_clean_flight_status();
DROP FUNCTION IF EXISTS quarantine.get_invalid_flight_status();
DROP FUNCTION IF EXISTS silver.validate_flight_status();

CREATE FUNCTION silver.validate_flight_status()
RETURNS TABLE (
    event_id               text,
    flight_key             text,
    flight_date_raw        text,
    flight_date            date,
    status_raw             text,
    status                 text,
    delay_raw              text,
    delay_minutes          integer,   -- NULL when Cancelled
    reported_delay_minutes integer,
    update_time_raw        text,
    update_time            timestamptz,
    message_value          text,
    rn                     bigint,    -- 1 = first copy of an exact duplicate
    rejection_reason       text,
    kafka_topic            text,
    kafka_partition        integer,
    kafka_offset           bigint,
    batch_id               bigint
)
LANGUAGE sql
STABLE
AS $function$
    WITH parsed AS (
        SELECT b.*, silver.try_jsonb(b.message_value) AS j
        FROM bronze.flight_status_events b
    ),
    fields AS (
        SELECT
            p.*,
            jsonb_typeof(p.j) = 'object'                        AS is_object,
            NULLIF(UPPER(BTRIM(p.j ->> 'event_id')), '')        AS f_event_id,
            NULLIF(UPPER(BTRIM(p.j ->> 'flight_id')), '')       AS f_flight_key,
            NULLIF(BTRIM(p.j ->> 'flight_date'), '')            AS f_flight_date_raw,
            NULLIF(BTRIM(p.j ->> 'status'), '')                 AS f_status_raw,
            NULLIF(BTRIM(p.j ->> 'delay_minutes'), '')          AS f_delay_raw,
            NULLIF(BTRIM(p.j ->> 'update_time'), '')            AS f_update_time_raw
        FROM parsed p
    ),
    typed AS (
        SELECT
            f.*,
            silver.try_date(f.f_flight_date_raw)         AS f_flight_date,
            silver.try_timestamptz(f.f_update_time_raw)  AS f_update_time,
            silver.try_int(f.f_delay_raw)                AS f_delay,
            -- 'On Time', 'on-time', 'ONTIME' -> 'On Time'; 'Canceled' -> 'Cancelled'
            CASE lower(regexp_replace(f.f_status_raw, '[^a-zA-Z]', '', 'g'))
                WHEN 'ontime'    THEN 'On Time'
                WHEN 'delayed'   THEN 'Delayed'
                WHEN 'cancelled' THEN 'Cancelled'
                WHEN 'canceled'  THEN 'Cancelled'
            END                                          AS f_status
        FROM fields f
    ),
    counted AS (
        SELECT
            t.*,
            COUNT(*) OVER (PARTITION BY t.f_event_id) AS id_count,
            COUNT(*) OVER (PARTITION BY t.f_event_id, t.f_flight_key, t.f_flight_date, t.f_status,
                                        t.f_delay, t.f_update_time) AS same_count,
            ROW_NUMBER() OVER (PARTITION BY t.f_event_id ORDER BY t.event_seq) AS rn
        FROM typed t
    )
    SELECT
        c.f_event_id,
        c.f_flight_key,
        c.f_flight_date_raw,
        c.f_flight_date,
        c.f_status_raw,
        c.f_status,
        c.f_delay_raw,
        CASE WHEN c.f_status = 'Cancelled' THEN NULL ELSE c.f_delay END,
        c.f_delay,
        c.f_update_time_raw,
        c.f_update_time,
        c.message_value,
        c.rn,
        CASE
            WHEN c.message_value IS NULL OR BTRIM(c.message_value) = '' THEN 'Empty message'
            WHEN c.j IS NULL      THEN 'Message is not valid JSON'
            WHEN NOT c.is_object  THEN 'Message is not a JSON object'
            ELSE NULLIF(CONCAT_WS('; ',
                CASE WHEN c.f_event_id IS NULL THEN 'Missing event id' END,
                CASE WHEN c.f_flight_key IS NULL THEN 'Missing flight id'
                     WHEN NOT EXISTS (SELECT 1 FROM silver.flights_clean fl
                                      WHERE fl.flight_key = c.f_flight_key)
                     THEN 'Flight not found' END,
                CASE WHEN c.f_flight_date_raw IS NULL THEN 'Missing flight date'
                     WHEN c.f_flight_date IS NULL     THEN 'Invalid flight date' END,
                CASE WHEN c.f_status_raw IS NULL THEN 'Missing status'
                     WHEN c.f_status IS NULL     THEN 'Unknown status' END,
                CASE WHEN c.f_delay_raw IS NULL AND c.f_status IS DISTINCT FROM 'Cancelled'
                                                     THEN 'Missing delay minutes'
                     WHEN c.f_delay_raw IS NOT NULL AND c.f_delay IS NULL
                                                     THEN 'Invalid delay minutes'
                     WHEN c.f_delay < 0              THEN 'Negative delay minutes'
                     WHEN c.f_status = 'Delayed' AND c.f_delay = 0
                                                     THEN 'Delayed without delay minutes'
                     WHEN c.f_status = 'On Time' AND c.f_delay > 0
                                                     THEN 'On Time with delay minutes' END,
                CASE WHEN c.f_update_time_raw IS NULL THEN 'Missing update time'
                     WHEN c.f_update_time IS NULL     THEN 'Invalid update time' END,
                CASE WHEN c.f_event_id IS NOT NULL AND c.id_count > c.same_count
                     THEN 'Duplicate event id with conflicting values' END
            ), '')
        END,
        c.kafka_topic,
        c.kafka_partition,
        c.kafka_offset,
        c.batch_id
    FROM counted c;
$function$;

CREATE FUNCTION silver.get_clean_flight_status()
RETURNS TABLE (
    event_id               text,
    flight_key             text,
    flight_date            date,
    status                 text,
    delay_minutes          integer,
    reported_delay_minutes integer,
    update_time            timestamptz,
    kafka_topic            text,
    kafka_partition        integer,
    kafka_offset           bigint,
    batch_id               bigint
)
LANGUAGE sql
STABLE
AS $function$
    SELECT v.event_id, v.flight_key, v.flight_date, v.status, v.delay_minutes,
           v.reported_delay_minutes, v.update_time,
           v.kafka_topic, v.kafka_partition, v.kafka_offset, v.batch_id
    FROM silver.validate_flight_status() v
    WHERE v.rejection_reason IS NULL
      AND v.rn = 1;
$function$;

CREATE FUNCTION quarantine.get_invalid_flight_status()
RETURNS TABLE (
    event_id         text,
    flight_key       text,
    flight_date      text,
    status           text,
    delay_minutes    text,
    update_time      text,
    message_value    text,
    rejection_reason text,
    kafka_topic      text,
    kafka_partition  integer,
    kafka_offset     bigint,
    batch_id         bigint
)
LANGUAGE sql
STABLE
AS $function$
    SELECT v.event_id, v.flight_key, v.flight_date_raw, v.status_raw, v.delay_raw, v.update_time_raw,
           v.message_value, v.rejection_reason,
           v.kafka_topic, v.kafka_partition, v.kafka_offset, v.batch_id
    FROM silver.validate_flight_status() v
    WHERE v.rejection_reason IS NOT NULL;
$function$;


-- =====================================================
-- Loads (same pattern as the other datasets)
-- =====================================================
CREATE OR REPLACE PROCEDURE silver.load_flight_status()
LANGUAGE plpgsql
AS $procedure$
BEGIN
    INSERT INTO silver.flight_status_events_clean (
        event_id, flight_key, flight_date, status, delay_minutes, reported_delay_minutes, update_time,
        kafka_topic, kafka_partition, kafka_offset, batch_id
    )
    SELECT event_id, flight_key, flight_date, status, delay_minutes, reported_delay_minutes, update_time,
           kafka_topic, kafka_partition, kafka_offset, batch_id
    FROM silver.get_clean_flight_status()

    ON CONFLICT (event_id)
    DO UPDATE SET
        flight_key             = EXCLUDED.flight_key,
        flight_date            = EXCLUDED.flight_date,
        status                 = EXCLUDED.status,
        delay_minutes          = EXCLUDED.delay_minutes,
        reported_delay_minutes = EXCLUDED.reported_delay_minutes,
        update_time            = EXCLUDED.update_time,
        kafka_topic            = EXCLUDED.kafka_topic,
        kafka_partition        = EXCLUDED.kafka_partition,
        kafka_offset           = EXCLUDED.kafka_offset,
        batch_id               = EXCLUDED.batch_id,
        loaded_at              = now()

    WHERE (silver.flight_status_events_clean.flight_key, silver.flight_status_events_clean.flight_date,
           silver.flight_status_events_clean.status, silver.flight_status_events_clean.delay_minutes,
           silver.flight_status_events_clean.reported_delay_minutes, silver.flight_status_events_clean.update_time)
          IS DISTINCT FROM
          (EXCLUDED.flight_key, EXCLUDED.flight_date, EXCLUDED.status, EXCLUDED.delay_minutes,
           EXCLUDED.reported_delay_minutes, EXCLUDED.update_time);
END;
$procedure$;

-- Insert newly rejected messages -> close rows that no longer fail -> remove now-invalid events from Silver.
-- An event leaves Silver when it turns invalid later, e.g. its flight is quarantined by a new flights file.
CREATE OR REPLACE PROCEDURE quarantine.load_invalid_flight_status()
LANGUAGE plpgsql
AS $procedure$
BEGIN
    CREATE TEMP TABLE tmp_invalid_flight_status ON COMMIT DROP AS
    SELECT * FROM quarantine.get_invalid_flight_status();

    INSERT INTO quarantine.flight_status_events (
        event_id, flight_key, flight_date, status, delay_minutes, update_time, message_value,
        rejection_reason, kafka_topic, kafka_partition, kafka_offset, batch_id
    )
    SELECT i.event_id, i.flight_key, i.flight_date, i.status, i.delay_minutes, i.update_time, i.message_value,
           i.rejection_reason, i.kafka_topic, i.kafka_partition, i.kafka_offset, i.batch_id
    FROM tmp_invalid_flight_status i
    WHERE NOT EXISTS (
        SELECT 1 FROM quarantine.flight_status_events q
        WHERE q.resolved_at IS NULL
          AND q.kafka_topic      = i.kafka_topic
          AND q.kafka_partition  = i.kafka_partition
          AND q.kafka_offset     = i.kafka_offset
          AND q.rejection_reason = i.rejection_reason
    );

    UPDATE quarantine.flight_status_events q
    SET resolved_at = now()
    WHERE q.resolved_at IS NULL
      AND NOT EXISTS (
        SELECT 1 FROM tmp_invalid_flight_status i
        WHERE q.kafka_topic      = i.kafka_topic
          AND q.kafka_partition  = i.kafka_partition
          AND q.kafka_offset     = i.kafka_offset
          AND q.rejection_reason = i.rejection_reason
    );

    DELETE FROM silver.flight_status_events_clean c
    WHERE c.event_id IN (
        SELECT event_id FROM tmp_invalid_flight_status WHERE event_id IS NOT NULL
    );

    DROP TABLE tmp_invalid_flight_status;
END;
$procedure$;

COMMIT;

-- First load (when bronze already has messages)
CALL silver.load_flight_status();
CALL quarantine.load_invalid_flight_status();
