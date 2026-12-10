-- =====================================================
-- SILVER: data quality, gap fixes, and row lineage
--
-- A. Lineage      : audit.load_batches + audit.start_batch() / audit.finish_batch().
--                   Every bronze, silver and quarantine row carries
--                   batch_id, source_file, source_row_no (the file line it came from).
-- 1. Airports     : standardise countries, fill known missing city/country
-- 2. Passengers   : email + loyalty validation, conflicting-duplicate check,
--                   quarantine procedure, quarantine table moved to quarantine schema
-- 3. Airlines     : rejected rows are quarantined instead of silently dropped
-- 4. Flights      : conflicting duplicate flight keys are quarantined
-- 5. Corporate    : passenger keys normalised (P00001 -> P1)
-- 6. Travel agency: passenger keys normalised, PassengerID format check,
--                   conflicting duplicates quarantined instead of silently collapsed
-- 7. Quarantine   : resolved_at on every table; a row closes when the record is fixed
--                   or its rejection reason changes; quarantined_at NOT NULL
-- 8. Constraints  : flights_clean -> airports_clean foreign keys, RLS on every table
--
-- How a loader (Pentaho, the upload app, or SQL) uses lineage:
--   1. SELECT audit.start_batch('travel_agency_sales_001.csv', 'bronze.travel_agency_sales');
--        -> returns the batch id (Pentaho: set it as ${BATCH_ID})
--   2. Insert the file into bronze with batch_id = ${BATCH_ID}, source_file = the file name,
--      source_row_no = data line number (1 = first line after the header)
--   3. SELECT audit.finish_batch(${BATCH_ID});   -- records the row count, status LOADED
--      (on error: SELECT audit.fail_batch(${BATCH_ID}, 'message');)
--   4. Run the silver and quarantine loads below.
--
-- Quarantine procedures follow one pattern:
--   insert newly invalid rows -> close rows that no longer fail -> remove now-invalid rows from Silver.
-- Silver rows are only removed when they are invalid, never because they are absent
-- from bronze (a bronze table can be replaced by a new upload).
--
-- Run order (also at the end of this file):
--   airports -> airlines -> flights -> passengers -> corporate sales -> travel agency sales
--   each: CALL silver.load_<x>();  CALL quarantine.load_invalid_<x>();
-- =====================================================

BEGIN;

-- =====================================================
-- 0. Shared helpers
-- =====================================================
CREATE OR REPLACE FUNCTION silver.normalize_passenger_key(p_key text)
RETURNS text
LANGUAGE sql
IMMUTABLE PARALLEL SAFE
AS $function$
    -- 'P03623' -> 'P3623'. Expects a key that already matches ^P[0-9]+$.
    SELECT 'P' || COALESCE(NULLIF(LTRIM(SUBSTR(UPPER(BTRIM(p_key)), 2), '0'), ''), '0');
$function$;


-- =====================================================
-- A. Lineage: load batches
-- =====================================================
CREATE TABLE IF NOT EXISTS audit.load_batches (
    batch_id        bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_file     text        NOT NULL,
    target_table    text        NOT NULL,            -- e.g. 'bronze.travel_agency_sales'
    status          text        NOT NULL DEFAULT 'STARTED'
                                CHECK (status IN ('STARTED', 'LOADED', 'FAILED')),
    row_count       integer,
    started_at      timestamptz NOT NULL DEFAULT now(),
    finished_at     timestamptz,
    loaded_by       text        NOT NULL DEFAULT current_user,
    pipeline_run_id uuid,                            -- optional link to audit.pipeline_runs
    notes           text
);

ALTER TABLE audit.load_batches ENABLE ROW LEVEL SECURITY;


-- Open a batch and return its id (the ${BATCH_ID} a loader stamps on every row)
CREATE OR REPLACE FUNCTION audit.start_batch(
    p_source_file     text,
    p_target_table    text,
    p_pipeline_run_id uuid DEFAULT NULL
)
RETURNS bigint
LANGUAGE plpgsql
AS $function$
DECLARE
    v_target regclass := to_regclass(p_target_table);
    v_batch  bigint;
BEGIN
    IF NULLIF(BTRIM(p_source_file), '') IS NULL THEN
        RAISE EXCEPTION 'start_batch: source file is required';
    END IF;

    IF v_target IS NULL THEN
        RAISE EXCEPTION 'start_batch: table % does not exist', p_target_table;
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_attribute
        WHERE attrelid = v_target AND attname = 'batch_id' AND NOT attisdropped
    ) THEN
        RAISE EXCEPTION 'start_batch: table % has no batch_id column', p_target_table;
    END IF;

    INSERT INTO audit.load_batches (source_file, target_table, pipeline_run_id)
    VALUES (BTRIM(p_source_file), v_target::text, p_pipeline_run_id)
    RETURNING batch_id INTO v_batch;

    RETURN v_batch;
END;
$function$;


-- Close a batch: count the rows that arrived with it
CREATE OR REPLACE FUNCTION audit.finish_batch(p_batch_id bigint)
RETURNS integer
LANGUAGE plpgsql
AS $function$
DECLARE
    v_target regclass;
    v_rows   integer;
BEGIN
    SELECT to_regclass(b.target_table) INTO v_target
    FROM audit.load_batches b
    WHERE b.batch_id = p_batch_id AND b.status = 'STARTED';

    IF v_target IS NULL THEN
        RAISE EXCEPTION 'finish_batch: batch % is not open', p_batch_id;
    END IF;

    EXECUTE format('SELECT count(*) FROM %s WHERE batch_id = $1', v_target)
    INTO v_rows
    USING p_batch_id;

    UPDATE audit.load_batches
    SET status = 'LOADED', row_count = v_rows, finished_at = now()
    WHERE batch_id = p_batch_id;

    RETURN v_rows;
END;
$function$;


-- Mark a batch failed (the loader's error path)
CREATE OR REPLACE FUNCTION audit.fail_batch(p_batch_id bigint, p_message text)
RETURNS void
LANGUAGE sql
AS $function$
    UPDATE audit.load_batches
    SET status = 'FAILED', finished_at = now(), notes = p_message
    WHERE batch_id = p_batch_id AND status = 'STARTED';
$function$;


-- Lineage columns on every bronze table
DO $$
DECLARE
    t text;
BEGIN
    FOREACH t IN ARRAY ARRAY[
        'bronze.airlines', 'bronze.airports', 'bronze.airports_supplemental', 'bronze.flights',
        'bronze.passengers', 'bronze.corporate_sales', 'bronze.travel_agency_sales'
    ] LOOP
        EXECUTE format('ALTER TABLE %s ADD COLUMN IF NOT EXISTS batch_id bigint', t);
        EXECUTE format('ALTER TABLE %s ADD COLUMN IF NOT EXISTS source_file text', t);
        EXECUTE format('ALTER TABLE %s ADD COLUMN IF NOT EXISTS source_row_no integer', t);

        IF NOT EXISTS (
            SELECT 1 FROM pg_constraint
            WHERE conrelid = t::regclass AND conname = split_part(t, '.', 2) || '_batch_fk'
        ) THEN
            EXECUTE format(
                'ALTER TABLE %s ADD CONSTRAINT %I FOREIGN KEY (batch_id) REFERENCES audit.load_batches (batch_id)',
                t, split_part(t, '.', 2) || '_batch_fk');
        END IF;
    END LOOP;
END $$;


-- Backfill: rows loaded before batch tracking get one batch per table.
-- Their original line numbers are unknown, so source_row_no stays NULL.
DO $$
DECLARE
    r       record;
    v_rows  integer;
    v_batch bigint;
BEGIN
    FOR r IN
        SELECT * FROM (VALUES
            ('bronze.airlines',              'airlines.csv'),
            ('bronze.airports',              'airports.csv'),
            ('bronze.airports_supplemental', 'airports_supplemental (manual entry)'),
            ('bronze.flights',               'flights.csv'),
            ('bronze.passengers',            'passengers.csv'),
            ('bronze.corporate_sales',       'corporate_sales.sql'),
            ('bronze.travel_agency_sales',   'travel_agency_sales_001.csv')
        ) AS v (target_table, source_file)
    LOOP
        EXECUTE format('SELECT count(*) FROM %s WHERE batch_id IS NULL', r.target_table) INTO v_rows;

        IF v_rows > 0 THEN
            INSERT INTO audit.load_batches (source_file, target_table, status, row_count, finished_at, notes)
            VALUES (r.source_file, r.target_table, 'LOADED', v_rows, now(),
                    'Backfill: loaded before batch tracking; original line numbers unknown')
            RETURNING batch_id INTO v_batch;

            EXECUTE format('UPDATE %s SET batch_id = $1, source_file = $2 WHERE batch_id IS NULL', r.target_table)
            USING v_batch, r.source_file;
        END IF;
    END LOOP;
END $$;


-- =====================================================
-- 7. Quarantine tables (before the routines that use them)
-- =====================================================

-- Passengers quarantine lives with the others
DO $$
BEGIN
    IF to_regclass('silver.passengers_quarantine') IS NOT NULL
       AND to_regclass('quarantine.passengers') IS NULL THEN
        ALTER TABLE silver.passengers_quarantine SET SCHEMA quarantine;
        ALTER TABLE quarantine.passengers_quarantine RENAME TO passengers;
    END IF;
END $$;

CREATE TABLE IF NOT EXISTS quarantine.airlines (
    quarantine_id    bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    airline_key      text,
    airline_name     text,
    alliance         text,
    rejection_reason text        NOT NULL,
    quarantined_at   timestamptz NOT NULL DEFAULT now()
);

-- resolved_at: set when validation no longer produces this row
-- (fixed in bronze, or now failing for a different reason). NULL = still open.
-- Lineage: the file and line the rejected row came from.
DO $$
DECLARE
    t text;
BEGIN
    FOREACH t IN ARRAY ARRAY[
        'quarantine.airlines', 'quarantine.flights', 'quarantine.passengers',
        'quarantine.corporate_sales', 'quarantine.travel_agency_sales'
    ] LOOP
        EXECUTE format('ALTER TABLE %s ADD COLUMN IF NOT EXISTS resolved_at timestamptz', t);
        EXECUTE format('ALTER TABLE %s ADD COLUMN IF NOT EXISTS batch_id bigint', t);
        EXECUTE format('ALTER TABLE %s ADD COLUMN IF NOT EXISTS source_file text', t);
        EXECUTE format('ALTER TABLE %s ADD COLUMN IF NOT EXISTS source_row_no integer', t);
        EXECUTE format('ALTER TABLE %s ALTER COLUMN quarantined_at SET DEFAULT now()', t);
        EXECUTE format('ALTER TABLE %s ALTER COLUMN quarantined_at SET NOT NULL', t);
    END LOOP;
END $$;

-- Existing quarantine rows came from the backfilled bronze loads
UPDATE quarantine.flights q
SET batch_id = b.batch_id, source_file = b.source_file
FROM audit.load_batches b
WHERE q.batch_id IS NULL AND b.target_table = 'bronze.flights' AND b.notes LIKE 'Backfill:%';

UPDATE quarantine.passengers q
SET batch_id = b.batch_id, source_file = b.source_file
FROM audit.load_batches b
WHERE q.batch_id IS NULL AND b.target_table = 'bronze.passengers' AND b.notes LIKE 'Backfill:%';

UPDATE quarantine.corporate_sales q
SET batch_id = b.batch_id, source_file = b.source_file
FROM audit.load_batches b
WHERE q.batch_id IS NULL AND b.target_table = 'bronze.corporate_sales' AND b.notes LIKE 'Backfill:%';

UPDATE quarantine.travel_agency_sales q
SET batch_id = b.batch_id, source_file = b.source_file
FROM audit.load_batches b
WHERE q.batch_id IS NULL AND b.target_table = 'bronze.travel_agency_sales' AND b.notes LIKE 'Backfill:%';


-- Lineage columns on every silver clean table: the batch that produced the current values
DO $$
DECLARE
    t text;
BEGIN
    FOREACH t IN ARRAY ARRAY[
        'silver.airlines_clean', 'silver.airports_clean', 'silver.flights_clean',
        'silver.passengers_clean', 'silver.corporate_sales_clean', 'silver.travel_agency_sales_clean'
    ] LOOP
        EXECUTE format('ALTER TABLE %s ADD COLUMN IF NOT EXISTS batch_id bigint', t);
        EXECUTE format('ALTER TABLE %s ADD COLUMN IF NOT EXISTS source_file text', t);
        EXECUTE format('ALTER TABLE %s ADD COLUMN IF NOT EXISTS source_row_no integer', t);
    END LOOP;
END $$;


-- Routines whose output columns change must be dropped first
-- (none are referenced by views; procedures resolve them at run time)
DROP FUNCTION IF EXISTS silver.get_clean_airlines();
DROP FUNCTION IF EXISTS silver.get_clean_airports();
DROP FUNCTION IF EXISTS silver.get_clean_flights();
DROP FUNCTION IF EXISTS quarantine.get_invalid_flights();
DROP FUNCTION IF EXISTS silver.get_clean_passengers();
DROP FUNCTION IF EXISTS silver.validate_corporate_sales();
DROP FUNCTION IF EXISTS silver.get_clean_corporate_sales();
DROP FUNCTION IF EXISTS quarantine.get_invalid_corporate_sales();
DROP FUNCTION IF EXISTS silver.parse_travel_agency_sales();
DROP FUNCTION IF EXISTS silver.get_clean_travel_agency_sales();
DROP FUNCTION IF EXISTS quarantine.get_invalid_travel_agency_sales();


-- =====================================================
-- 1. Airports
-- =====================================================
CREATE FUNCTION silver.get_clean_airports()
RETURNS TABLE (
    airport_key   text,
    airport_name  text,
    city          text,
    country       text,
    batch_id      bigint,
    source_file   text,
    source_row_no integer
)
LANGUAGE sql
AS $function$
    -- Original airport records: one per key (MDW keeps the preferred name)
    WITH original_airports AS (
        SELECT DISTINCT ON (TRIM(a."AirportKey"))
            TRIM(a."AirportKey") AS airport_key,
            CASE
                WHEN TRIM(a."AirportKey") = 'MDW'
                    THEN 'Chicago Midway International Airport'
                ELSE TRIM(a."AirportName")
            END AS airport_name,
            NULLIF(TRIM(a."City"), '')    AS city,
            NULLIF(TRIM(a."Country"), '') AS country,
            a.batch_id, a.source_file, a.source_row_no
        FROM bronze.airports a
        WHERE a."AirportKey" IS NOT NULL
          AND TRIM(a."AirportKey") <> ''
          AND a."AirportName" IS NOT NULL
          AND TRIM(a."AirportName") <> ''
        ORDER BY
            TRIM(a."AirportKey"),
            CASE
                WHEN TRIM(a."AirportKey") = 'MDW'
                 AND TRIM(a."AirportName") = 'Chicago Midway International Airport'
                    THEN 1
                ELSE 2
            END,
            a.batch_id DESC, a.source_row_no      -- latest batch wins
    ),

    -- Supplemental airport records (codes missing from the original file)
    supplemental_airports AS (
        SELECT
            TRIM(s.airport_key)         AS airport_key,
            TRIM(s.airport_name)        AS airport_name,
            NULLIF(TRIM(s.city), '')    AS city,
            NULLIF(TRIM(s.country), '') AS country,
            s.batch_id, s.source_file, s.source_row_no
        FROM bronze.airports_supplemental s
        WHERE s.airport_key IS NOT NULL
          AND TRIM(s.airport_key) <> ''
          AND s.airport_name IS NOT NULL
          AND TRIM(s.airport_name) <> ''
    ),

    -- Original records take priority if a key exists in both sources
    combined AS (
        SELECT o.* FROM original_airports o
        UNION ALL
        SELECT s.* FROM supplemental_airports s
        WHERE NOT EXISTS (SELECT 1 FROM original_airports o WHERE o.airport_key = s.airport_key)
    ),

    -- Known corrections, identified from the IATA code. Applied over the source value.
    corrections (airport_key, city, country) AS (
        VALUES
            ('CAN', 'Guangzhou'::text,    NULL::text),
            ('EZE', 'Buenos Aires',       NULL),
            ('MIA', 'Miami',              NULL),
            ('PHX', NULL,                 'United States'),
            ('SMF', NULL,                 'United States'),
            ('OSL', NULL,                 'Norway')          -- source has the city 'Oslo' as country
    )

    SELECT
        c.airport_key,
        c.airport_name,
        COALESCE(fix.city, c.city) AS city,
        COALESCE(
            fix.country,
            CASE
                WHEN LOWER(c.country) IN ('us', 'usa', 'u.s.', 'u.s.a', 'u.s.a.',
                                          'united states', 'united states of america', 'america')
                    THEN 'United States'
                WHEN LOWER(c.country) IN ('uk', 'u.k.', 'united kingdom', 'great britain',
                                          'england', 'scotland', 'wales', 'northern ireland')
                    THEN 'United Kingdom'
                ELSE c.country
            END
        ) AS country,
        c.batch_id, c.source_file, c.source_row_no
    FROM combined c
    LEFT JOIN corrections fix ON fix.airport_key = c.airport_key;
$function$;

CREATE OR REPLACE PROCEDURE silver.load_airports()
LANGUAGE plpgsql
AS $procedure$
BEGIN
    INSERT INTO silver.airports_clean (
        airport_key, airport_name, city, country, batch_id, source_file, source_row_no
    )
    SELECT airport_key, airport_name, city, country, batch_id, source_file, source_row_no
    FROM silver.get_clean_airports()

    ON CONFLICT (airport_key)
    DO UPDATE SET
        airport_name  = EXCLUDED.airport_name,
        city          = EXCLUDED.city,
        country       = EXCLUDED.country,
        batch_id      = EXCLUDED.batch_id,
        source_file   = EXCLUDED.source_file,
        source_row_no = EXCLUDED.source_row_no

    -- Only when a value changed; lineage then points at the batch that changed it
    WHERE (silver.airports_clean.airport_name, silver.airports_clean.city, silver.airports_clean.country)
          IS DISTINCT FROM
          (EXCLUDED.airport_name, EXCLUDED.city, EXCLUDED.country);
END;
$procedure$;


-- =====================================================
-- 3. Airlines
-- =====================================================
CREATE OR REPLACE FUNCTION silver.validate_airlines()
RETURNS TABLE (
    airline_key      text,
    airline_name     text,
    alliance         text,     -- as in the source (trimmed)
    alliance_std     text,     -- standardised spelling
    rn               bigint,   -- 1 = preferred copy of an exact duplicate (latest batch)
    rejection_reason text,
    batch_id         bigint,
    source_file      text,
    source_row_no    integer
)
LANGUAGE sql
AS $function$
    WITH src AS (
        SELECT
            silver.clean_text(b."AirlineKey")  AS airline_key,
            silver.clean_text(b."AirlineName") AS airline_name,
            silver.clean_text(b."Alliance")    AS alliance,
            b.batch_id, b.source_file, b.source_row_no
        FROM bronze.airlines b
    ),
    std AS (
        SELECT
            s.*,
            CASE LOWER(s.alliance)
                WHEN 'star alliance' THEN 'Star Alliance'
                WHEN 'oneworld'      THEN 'Oneworld'
                WHEN 'skyteam'       THEN 'SkyTeam'
            END AS alliance_std
        FROM src s
    ),
    counted AS (
        SELECT
            d.*,
            COUNT(*) OVER (PARTITION BY d.airline_key)                                 AS id_count,
            COUNT(*) OVER (PARTITION BY d.airline_key, d.airline_name, d.alliance_std) AS same_count,
            ROW_NUMBER() OVER (PARTITION BY d.airline_key
                               ORDER BY d.batch_id DESC, d.source_row_no)              AS rn
        FROM std d
    )
    SELECT
        c.airline_key,
        c.airline_name,
        c.alliance,
        c.alliance_std,
        c.rn,
        NULLIF(CONCAT_WS('; ',
            CASE WHEN c.airline_key  IS NULL THEN 'Missing airline key' END,
            CASE WHEN c.airline_name IS NULL THEN 'Missing airline name' END,
            CASE WHEN c.alliance IS NOT NULL AND c.alliance_std IS NULL THEN 'Unknown alliance' END,
            CASE WHEN c.airline_key IS NOT NULL AND c.id_count > c.same_count
                 THEN 'Duplicate airline key with conflicting values' END
        ), '') AS rejection_reason,
        c.batch_id, c.source_file, c.source_row_no
    FROM counted c;
$function$;

CREATE FUNCTION silver.get_clean_airlines()
RETURNS TABLE (
    airline_key   text,
    airline_name  text,
    alliance      text,
    batch_id      bigint,
    source_file   text,
    source_row_no integer
)
LANGUAGE sql
AS $function$
    SELECT v.airline_key, v.airline_name, v.alliance_std,
           v.batch_id, v.source_file, v.source_row_no
    FROM silver.validate_airlines() v
    WHERE v.rejection_reason IS NULL
      AND v.rn = 1;            -- exact duplicates collapse to one
$function$;

CREATE OR REPLACE FUNCTION quarantine.get_invalid_airlines()
RETURNS TABLE (
    airline_key      text,
    airline_name     text,
    alliance         text,
    rejection_reason text,
    batch_id         bigint,
    source_file      text,
    source_row_no    integer
)
LANGUAGE sql
AS $function$
    SELECT v.airline_key, v.airline_name, v.alliance, v.rejection_reason,
           v.batch_id, v.source_file, v.source_row_no
    FROM silver.validate_airlines() v
    WHERE v.rejection_reason IS NOT NULL;
$function$;

CREATE OR REPLACE PROCEDURE silver.load_airlines()
LANGUAGE plpgsql
AS $procedure$
BEGIN
    INSERT INTO silver.airlines_clean (
        airline_key, airline_name, alliance, batch_id, source_file, source_row_no
    )
    SELECT airline_key, airline_name, alliance, batch_id, source_file, source_row_no
    FROM silver.get_clean_airlines()

    ON CONFLICT (airline_key)
    DO UPDATE SET
        airline_name  = EXCLUDED.airline_name,
        alliance      = EXCLUDED.alliance,
        batch_id      = EXCLUDED.batch_id,
        source_file   = EXCLUDED.source_file,
        source_row_no = EXCLUDED.source_row_no

    WHERE (silver.airlines_clean.airline_name, silver.airlines_clean.alliance)
          IS DISTINCT FROM
          (EXCLUDED.airline_name, EXCLUDED.alliance);
END;
$procedure$;

CREATE OR REPLACE PROCEDURE quarantine.load_invalid_airlines()
LANGUAGE plpgsql
AS $procedure$
BEGIN
    -- One open row per distinct problem; lineage of its first occurrence
    INSERT INTO quarantine.airlines (
        airline_key, airline_name, alliance, rejection_reason, batch_id, source_file, source_row_no
    )
    SELECT DISTINCT ON (i.airline_key, i.airline_name, i.alliance, i.rejection_reason)
        i.airline_key, i.airline_name, i.alliance, i.rejection_reason,
        i.batch_id, i.source_file, i.source_row_no
    FROM quarantine.get_invalid_airlines() i
    WHERE NOT EXISTS (
        SELECT 1 FROM quarantine.airlines q
        WHERE q.resolved_at IS NULL
          AND q.airline_key      IS NOT DISTINCT FROM i.airline_key
          AND q.airline_name     IS NOT DISTINCT FROM i.airline_name
          AND q.alliance         IS NOT DISTINCT FROM i.alliance
          AND q.rejection_reason =                    i.rejection_reason
    )
    ORDER BY i.airline_key, i.airline_name, i.alliance, i.rejection_reason, i.batch_id, i.source_row_no;

    UPDATE quarantine.airlines q
    SET resolved_at = now()
    WHERE q.resolved_at IS NULL
      AND NOT EXISTS (
        SELECT 1 FROM quarantine.get_invalid_airlines() i
        WHERE q.airline_key      IS NOT DISTINCT FROM i.airline_key
          AND q.airline_name     IS NOT DISTINCT FROM i.airline_name
          AND q.alliance         IS NOT DISTINCT FROM i.alliance
          AND q.rejection_reason =                    i.rejection_reason
    );

    DELETE FROM silver.airlines_clean c
    WHERE c.airline_key IN (
        SELECT airline_key FROM quarantine.get_invalid_airlines() WHERE airline_key IS NOT NULL
    );
END;
$procedure$;


-- =====================================================
-- 4. Flights
-- =====================================================
CREATE OR REPLACE FUNCTION silver.validate_flights()
RETURNS TABLE (
    flight_key              text,
    origin_airport_key      text,
    destination_airport_key text,
    aircraft_type           text,
    rn                      bigint,   -- 1 = preferred copy of an exact duplicate (latest batch)
    rejection_reason        text,
    batch_id                bigint,
    source_file             text,
    source_row_no           integer
)
LANGUAGE sql
STABLE
AS $function$
    WITH src AS (
        SELECT
            NULLIF(TRIM(f."FlightKey"), '')                     AS flight_key,
            NULLIF(UPPER(TRIM(f."OriginAirportKey")), '')       AS origin_airport_key,
            NULLIF(UPPER(TRIM(f."DestinationAirportKey")), '')  AS destination_airport_key,
            NULLIF(TRIM(f."AircraftType"), '')                  AS aircraft_type,
            f.batch_id, f.source_file, f.source_row_no
        FROM bronze.flights f
    ),
    counted AS (
        SELECT
            s.*,
            COUNT(*) OVER (PARTITION BY s.flight_key) AS id_count,
            COUNT(*) OVER (PARTITION BY s.flight_key, s.origin_airport_key,
                                        s.destination_airport_key, s.aircraft_type) AS same_count,
            ROW_NUMBER() OVER (PARTITION BY s.flight_key
                               ORDER BY s.batch_id DESC, s.source_row_no) AS rn
        FROM src s
    )
    SELECT
        c.flight_key,
        c.origin_airport_key,
        c.destination_airport_key,
        c.aircraft_type,
        c.rn,
        NULLIF(CONCAT_WS('; ',
            CASE WHEN c.flight_key    IS NULL THEN 'Missing flight key' END,
            CASE WHEN c.aircraft_type IS NULL THEN 'Missing aircraft type' END,
            CASE WHEN c.origin_airport_key IS NULL THEN 'Missing origin airport'
                 WHEN NOT EXISTS (SELECT 1 FROM silver.airports_clean a
                                  WHERE a.airport_key = c.origin_airport_key)
                 THEN 'Origin airport not found' END,
            CASE WHEN c.destination_airport_key IS NULL THEN 'Missing destination airport'
                 WHEN NOT EXISTS (SELECT 1 FROM silver.airports_clean a
                                  WHERE a.airport_key = c.destination_airport_key)
                 THEN 'Destination airport not found' END,
            CASE WHEN c.flight_key IS NOT NULL AND c.id_count > c.same_count
                 THEN 'Duplicate flight key with conflicting values' END
        ), '') AS rejection_reason,
        c.batch_id, c.source_file, c.source_row_no
    FROM counted c;
$function$;

CREATE FUNCTION silver.get_clean_flights()
RETURNS TABLE (
    flight_key              text,
    origin_airport_key      text,
    destination_airport_key text,
    aircraft_type           text,
    batch_id                bigint,
    source_file             text,
    source_row_no           integer
)
LANGUAGE sql
STABLE
AS $function$
    SELECT v.flight_key, v.origin_airport_key, v.destination_airport_key, v.aircraft_type,
           v.batch_id, v.source_file, v.source_row_no
    FROM silver.validate_flights() v
    WHERE v.rejection_reason IS NULL
      AND v.rn = 1;
$function$;

CREATE FUNCTION quarantine.get_invalid_flights()
RETURNS TABLE (
    flight_key              text,
    origin_airport_key      text,
    destination_airport_key text,
    aircraft_type           text,
    rejection_reason        text,
    batch_id                bigint,
    source_file             text,
    source_row_no           integer
)
LANGUAGE sql
STABLE
AS $function$
    SELECT v.flight_key, v.origin_airport_key, v.destination_airport_key, v.aircraft_type,
           v.rejection_reason, v.batch_id, v.source_file, v.source_row_no
    FROM silver.validate_flights() v
    WHERE v.rejection_reason IS NOT NULL;
$function$;

CREATE OR REPLACE PROCEDURE silver.load_flights()
LANGUAGE plpgsql
AS $procedure$
BEGIN
    INSERT INTO silver.flights_clean (
        flight_key, origin_airport_key, destination_airport_key, aircraft_type,
        batch_id, source_file, source_row_no
    )
    SELECT flight_key, origin_airport_key, destination_airport_key, aircraft_type,
           batch_id, source_file, source_row_no
    FROM silver.get_clean_flights()

    ON CONFLICT (flight_key)
    DO UPDATE SET
        origin_airport_key      = EXCLUDED.origin_airport_key,
        destination_airport_key = EXCLUDED.destination_airport_key,
        aircraft_type           = EXCLUDED.aircraft_type,
        batch_id                = EXCLUDED.batch_id,
        source_file             = EXCLUDED.source_file,
        source_row_no           = EXCLUDED.source_row_no

    WHERE (silver.flights_clean.origin_airport_key, silver.flights_clean.destination_airport_key,
           silver.flights_clean.aircraft_type)
          IS DISTINCT FROM
          (EXCLUDED.origin_airport_key, EXCLUDED.destination_airport_key, EXCLUDED.aircraft_type);
END;
$procedure$;

CREATE OR REPLACE PROCEDURE quarantine.load_invalid_flights()
LANGUAGE plpgsql
AS $procedure$
BEGIN
    INSERT INTO quarantine.flights (
        flight_key, origin_airport_key, destination_airport_key, aircraft_type,
        rejection_reason, batch_id, source_file, source_row_no
    )
    SELECT DISTINCT ON (i.flight_key, i.origin_airport_key, i.destination_airport_key,
                        i.aircraft_type, i.rejection_reason)
        i.flight_key, i.origin_airport_key, i.destination_airport_key, i.aircraft_type,
        i.rejection_reason, i.batch_id, i.source_file, i.source_row_no
    FROM quarantine.get_invalid_flights() i
    WHERE NOT EXISTS (
        SELECT 1 FROM quarantine.flights q
        WHERE q.resolved_at IS NULL
          AND q.flight_key              IS NOT DISTINCT FROM i.flight_key
          AND q.origin_airport_key      IS NOT DISTINCT FROM i.origin_airport_key
          AND q.destination_airport_key IS NOT DISTINCT FROM i.destination_airport_key
          AND q.aircraft_type           IS NOT DISTINCT FROM i.aircraft_type
          AND q.rejection_reason        =                    i.rejection_reason
    )
    ORDER BY i.flight_key, i.origin_airport_key, i.destination_airport_key,
             i.aircraft_type, i.rejection_reason, i.batch_id, i.source_row_no;

    UPDATE quarantine.flights q
    SET resolved_at = now()
    WHERE q.resolved_at IS NULL
      AND NOT EXISTS (
        SELECT 1 FROM quarantine.get_invalid_flights() i
        WHERE q.flight_key              IS NOT DISTINCT FROM i.flight_key
          AND q.origin_airport_key      IS NOT DISTINCT FROM i.origin_airport_key
          AND q.destination_airport_key IS NOT DISTINCT FROM i.destination_airport_key
          AND q.aircraft_type           IS NOT DISTINCT FROM i.aircraft_type
          AND q.rejection_reason        =                    i.rejection_reason
    );

    DELETE FROM silver.flights_clean c
    WHERE c.flight_key IN (
        SELECT flight_key FROM quarantine.get_invalid_flights() WHERE flight_key IS NOT NULL
    );
END;
$procedure$;


-- =====================================================
-- 2. Passengers
-- =====================================================
CREATE OR REPLACE FUNCTION silver.validate_passengers()
RETURNS TABLE (
    passenger_key    text,     -- as in the source (trimmed)
    norm_key         text,     -- P03623 -> P3623; NULL when the key is malformed
    full_name        text,
    email            text,
    loyalty_status   text,     -- as in the source (trimmed)
    loyalty_std      text,     -- Bronze / Silver / Gold / Platinum
    rn               bigint,   -- 1 = preferred copy of an exact duplicate
    rejection_reason text,
    batch_id         bigint,
    source_file      text,
    source_row_no    integer
)
LANGUAGE sql
AS $function$
    WITH src AS (
        SELECT
            silver.clean_text(b."PassengerKey")  AS passenger_key,
            silver.clean_text(b."FullName")      AS full_name,
            silver.clean_text(b."Email")         AS email,
            silver.clean_text(b."LoyaltyStatus") AS loyalty_status,
            b.batch_id, b.source_file, b.source_row_no
        FROM bronze.passengers b
    ),
    std AS (
        SELECT
            s.*,
            CASE WHEN s.passenger_key ~ '^P[0-9]+$'
                 THEN silver.normalize_passenger_key(s.passenger_key) END AS norm_key,
            CASE LOWER(s.loyalty_status)
                WHEN 'bronze'   THEN 'Bronze'
                WHEN 'silver'   THEN 'Silver'
                WHEN 'gold'     THEN 'Gold'
                WHEN 'platinum' THEN 'Platinum'
            END AS loyalty_std
        FROM src s
    ),
    counted AS (
        SELECT
            d.*,
            COUNT(*) OVER (PARTITION BY d.norm_key) AS id_count,
            COUNT(*) OVER (PARTITION BY d.norm_key, d.full_name, LOWER(d.email), d.loyalty_std) AS same_count,
            -- Prefer the unpadded spelling of the key, then the latest batch
            ROW_NUMBER() OVER (PARTITION BY d.norm_key
                               ORDER BY (d.passenger_key = d.norm_key) DESC,
                                        d.batch_id DESC, d.source_row_no) AS rn
        FROM std d
    )
    SELECT
        c.passenger_key,
        c.norm_key,
        c.full_name,
        c.email,
        c.loyalty_status,
        c.loyalty_std,
        c.rn,
        NULLIF(CONCAT_WS('; ',
            CASE WHEN c.passenger_key IS NULL THEN 'Missing passenger key'
                 WHEN c.norm_key      IS NULL THEN 'Invalid passenger key' END,
            CASE WHEN c.full_name IS NULL THEN 'Missing passenger name' END,
            CASE WHEN c.email IS NULL THEN 'Missing email'
                 WHEN c.email !~ '^[^@[:space:]]+@[^@[:space:]]+\.[^@[:space:]]+$'
                 THEN 'Invalid email format' END,
            CASE WHEN c.loyalty_status IS NULL THEN 'Missing loyalty status'
                 WHEN c.loyalty_std    IS NULL THEN 'Invalid loyalty status' END,
            CASE WHEN c.norm_key IS NOT NULL AND c.id_count > c.same_count
                 THEN 'Duplicate passenger key with conflicting values' END
        ), '') AS rejection_reason,
        c.batch_id, c.source_file, c.source_row_no
    FROM counted c;
$function$;

CREATE FUNCTION silver.get_clean_passengers()
RETURNS TABLE (
    passenger_key  text,
    full_name      text,
    email          text,
    loyalty_status text,
    batch_id       bigint,
    source_file    text,
    source_row_no  integer
)
LANGUAGE sql
AS $function$
    SELECT v.norm_key, v.full_name, v.email, v.loyalty_std,
           v.batch_id, v.source_file, v.source_row_no
    FROM silver.validate_passengers() v
    WHERE v.rejection_reason IS NULL
      AND v.rn = 1;            -- exact duplicates collapse to one
$function$;

CREATE OR REPLACE FUNCTION quarantine.get_invalid_passengers()
RETURNS TABLE (
    passenger_key    text,
    full_name        text,
    email            text,
    loyalty_status   text,
    rejection_reason text,
    batch_id         bigint,
    source_file      text,
    source_row_no    integer
)
LANGUAGE sql
AS $function$
    SELECT v.passenger_key, v.full_name, v.email, v.loyalty_status, v.rejection_reason,
           v.batch_id, v.source_file, v.source_row_no
    FROM silver.validate_passengers() v
    WHERE v.rejection_reason IS NOT NULL;
$function$;

CREATE OR REPLACE PROCEDURE silver.load_passengers()
LANGUAGE plpgsql
AS $procedure$
BEGIN
    INSERT INTO silver.passengers_clean (
        passenger_key, full_name, email, loyalty_status, batch_id, source_file, source_row_no
    )
    SELECT passenger_key, full_name, email, loyalty_status, batch_id, source_file, source_row_no
    FROM silver.get_clean_passengers()

    ON CONFLICT (passenger_key)
    DO UPDATE SET
        full_name      = EXCLUDED.full_name,
        email          = EXCLUDED.email,
        loyalty_status = EXCLUDED.loyalty_status,
        batch_id       = EXCLUDED.batch_id,
        source_file    = EXCLUDED.source_file,
        source_row_no  = EXCLUDED.source_row_no

    WHERE (silver.passengers_clean.full_name, silver.passengers_clean.email,
           silver.passengers_clean.loyalty_status)
          IS DISTINCT FROM
          (EXCLUDED.full_name, EXCLUDED.email, EXCLUDED.loyalty_status);
END;
$procedure$;

CREATE OR REPLACE PROCEDURE quarantine.load_invalid_passengers()
LANGUAGE plpgsql
AS $procedure$
BEGIN
    INSERT INTO quarantine.passengers (
        passenger_key, full_name, email, loyalty_status, rejection_reason,
        batch_id, source_file, source_row_no
    )
    SELECT DISTINCT ON (i.passenger_key, i.full_name, i.email, i.loyalty_status, i.rejection_reason)
        i.passenger_key, i.full_name, i.email, i.loyalty_status, i.rejection_reason,
        i.batch_id, i.source_file, i.source_row_no
    FROM quarantine.get_invalid_passengers() i
    WHERE NOT EXISTS (
        SELECT 1 FROM quarantine.passengers q
        WHERE q.resolved_at IS NULL
          AND q.passenger_key    IS NOT DISTINCT FROM i.passenger_key
          AND q.full_name        IS NOT DISTINCT FROM i.full_name
          AND q.email            IS NOT DISTINCT FROM i.email
          AND q.loyalty_status   IS NOT DISTINCT FROM i.loyalty_status
          AND q.rejection_reason =                    i.rejection_reason
    )
    ORDER BY i.passenger_key, i.full_name, i.email, i.loyalty_status, i.rejection_reason,
             i.batch_id, i.source_row_no;

    UPDATE quarantine.passengers q
    SET resolved_at = now()
    WHERE q.resolved_at IS NULL
      AND NOT EXISTS (
        SELECT 1 FROM quarantine.get_invalid_passengers() i
        WHERE q.passenger_key    IS NOT DISTINCT FROM i.passenger_key
          AND q.full_name        IS NOT DISTINCT FROM i.full_name
          AND q.email            IS NOT DISTINCT FROM i.email
          AND q.loyalty_status   IS NOT DISTINCT FROM i.loyalty_status
          AND q.rejection_reason =                    i.rejection_reason
    );

    DELETE FROM silver.passengers_clean c
    WHERE c.passenger_key IN (
        SELECT v.norm_key FROM silver.validate_passengers() v
        WHERE v.rejection_reason IS NOT NULL AND v.norm_key IS NOT NULL
    );
END;
$procedure$;


-- =====================================================
-- 5. Corporate sales
-- (validation rules unchanged; keys normalised in Silver;
--  quarantine keeps the key as in the source)
-- =====================================================
CREATE FUNCTION silver.validate_corporate_sales()
RETURNS TABLE (
    transaction_id   integer,
    date_key         integer,
    sale_date        date,
    passenger_key    text,
    flight_key       text,
    ticket_price     numeric,
    taxes            numeric,
    baggage_fees     numeric,
    total_amount     numeric,
    passenger_found  boolean,
    rejection_reason text,
    batch_id         bigint,
    source_file      text,
    source_row_no    integer
)
LANGUAGE sql
AS $function$
    WITH src AS (
        SELECT
            s.transactionid                          AS transaction_id,
            s.datekey                                AS date_key,
            UPPER(silver.clean_text(s.passengerkey)) AS passenger_key,
            UPPER(silver.clean_text(s.flightkey))    AS flight_key,
            s.ticketprice                            AS ticket_price,
            s.taxes                                  AS taxes,
            s.baggagefees                            AS baggage_fees,
            s.totalamount                            AS total_amount,
            s.batch_id, s.source_file, s.source_row_no,
            -- Same transaction id appearing with different values
            COUNT(*) OVER (PARTITION BY s.transactionid) AS id_count,
            COUNT(*) OVER (PARTITION BY s.transactionid, s.datekey, s.passengerkey, s.flightkey,
                                        s.ticketprice, s.taxes, s.baggagefees, s.totalamount) AS same_count,
            ROW_NUMBER() OVER (PARTITION BY s.transactionid
                               ORDER BY s.batch_id DESC, s.source_row_no) AS rn
        FROM bronze.corporate_sales s
    ),
    dated AS (
        SELECT
            src.*,
            -- YYYYMMDD -> date, NULL when it isn't a real calendar date (never raises)
            CASE
                WHEN src.date_key BETWEEN 19000101 AND 21001231
                 AND (src.date_key / 100) % 100 BETWEEN 1 AND 12
                 AND src.date_key % 100 BETWEEN 1 AND 31
                 AND src.date_key % 100 <= EXTRACT(DAY FROM
                         make_date(src.date_key / 10000, (src.date_key / 100) % 100, 1)
                         + INTERVAL '1 month - 1 day')
                THEN make_date(src.date_key / 10000, (src.date_key / 100) % 100, src.date_key % 100)
            END AS sale_date
        FROM src
    )
    SELECT
        d.transaction_id,
        d.date_key,
        d.sale_date,
        d.passenger_key,
        d.flight_key,
        d.ticket_price,
        d.taxes,
        d.baggage_fees,
        d.total_amount,
        EXISTS (
            SELECT 1 FROM silver.passengers_clean p
            WHERE d.passenger_key ~ '^P[0-9]+$'
              AND p.passenger_key = silver.normalize_passenger_key(d.passenger_key)
        ) AS passenger_found,
        NULLIF(CONCAT_WS('; ',
            CASE WHEN d.transaction_id IS NULL THEN 'Missing transaction id' END,
            CASE WHEN d.id_count > d.same_count THEN 'Duplicate transaction id with conflicting values' END,
            CASE WHEN d.date_key IS NULL THEN 'Missing date'
                 WHEN d.sale_date IS NULL THEN 'Invalid date' END,
            CASE WHEN d.passenger_key IS NULL THEN 'Missing passenger key'
                 WHEN d.passenger_key !~ '^P[0-9]+$' THEN 'Invalid passenger key format' END,
            CASE WHEN d.flight_key IS NULL THEN 'Missing flight key'
                 WHEN NOT EXISTS (SELECT 1 FROM silver.flights_clean f WHERE f.flight_key = d.flight_key)
                 THEN 'Flight not found' END,
            CASE WHEN d.ticket_price IS NULL OR d.taxes IS NULL OR d.baggage_fees IS NULL OR d.total_amount IS NULL
                 THEN 'Missing amount' END,
            CASE WHEN d.ticket_price < 0 OR d.taxes < 0 OR d.baggage_fees < 0 OR d.total_amount < 0
                 THEN 'Negative amount' END,
            CASE WHEN d.total_amount <> d.ticket_price + d.taxes + d.baggage_fees
                 THEN 'Total amount does not equal ticket price + taxes + baggage fees' END
        ), '') AS rejection_reason,
        d.batch_id, d.source_file, d.source_row_no
    FROM dated d
    -- Exact duplicate rows collapse to one
    WHERE d.rn = 1 OR d.id_count > d.same_count;
$function$;

CREATE FUNCTION silver.get_clean_corporate_sales()
RETURNS TABLE (
    transaction_id   integer,
    date_key         integer,
    sale_date        date,
    passenger_key    text,
    flight_key       text,
    ticket_price     numeric,
    taxes            numeric,
    baggage_fees     numeric,
    total_amount     numeric,
    passenger_found  boolean,
    batch_id         bigint,
    source_file      text,
    source_row_no    integer
)
LANGUAGE sql
AS $function$
    SELECT
        v.transaction_id, v.date_key, v.sale_date,
        silver.normalize_passenger_key(v.passenger_key),   -- valid rows always match ^P[0-9]+$
        v.flight_key, v.ticket_price, v.taxes, v.baggage_fees, v.total_amount, v.passenger_found,
        v.batch_id, v.source_file, v.source_row_no
    FROM silver.validate_corporate_sales() v
    WHERE v.rejection_reason IS NULL;
$function$;

CREATE FUNCTION quarantine.get_invalid_corporate_sales()
RETURNS TABLE (
    transaction_id   integer,
    date_key         integer,
    passenger_key    text,
    flight_key       text,
    ticket_price     numeric,
    taxes            numeric,
    baggage_fees     numeric,
    total_amount     numeric,
    rejection_reason text,
    batch_id         bigint,
    source_file      text,
    source_row_no    integer
)
LANGUAGE sql
AS $function$
    SELECT
        v.transaction_id, v.date_key, v.passenger_key, v.flight_key,
        v.ticket_price, v.taxes, v.baggage_fees, v.total_amount, v.rejection_reason,
        v.batch_id, v.source_file, v.source_row_no
    FROM silver.validate_corporate_sales() v
    WHERE v.rejection_reason IS NOT NULL;
$function$;

CREATE OR REPLACE PROCEDURE silver.load_corporate_sales()
LANGUAGE plpgsql
AS $procedure$
BEGIN
    INSERT INTO silver.corporate_sales_clean (
        transaction_id, date_key, sale_date, passenger_key, flight_key,
        ticket_price, taxes, baggage_fees, total_amount, passenger_found,
        batch_id, source_file, source_row_no
    )
    SELECT
        transaction_id, date_key, sale_date, passenger_key, flight_key,
        ticket_price, taxes, baggage_fees, total_amount, passenger_found,
        batch_id, source_file, source_row_no
    FROM silver.get_clean_corporate_sales()

    ON CONFLICT (transaction_id)
    DO UPDATE SET
        date_key        = EXCLUDED.date_key,
        sale_date       = EXCLUDED.sale_date,
        passenger_key   = EXCLUDED.passenger_key,
        flight_key      = EXCLUDED.flight_key,
        ticket_price    = EXCLUDED.ticket_price,
        taxes           = EXCLUDED.taxes,
        baggage_fees    = EXCLUDED.baggage_fees,
        total_amount    = EXCLUDED.total_amount,
        passenger_found = EXCLUDED.passenger_found,
        batch_id        = EXCLUDED.batch_id,
        source_file     = EXCLUDED.source_file,
        source_row_no   = EXCLUDED.source_row_no

    -- Update only when a value has changed (passenger_found flips once passengers arrive)
    WHERE (silver.corporate_sales_clean.date_key, silver.corporate_sales_clean.passenger_key,
           silver.corporate_sales_clean.flight_key, silver.corporate_sales_clean.ticket_price,
           silver.corporate_sales_clean.taxes, silver.corporate_sales_clean.baggage_fees,
           silver.corporate_sales_clean.total_amount, silver.corporate_sales_clean.passenger_found)
          IS DISTINCT FROM
          (EXCLUDED.date_key, EXCLUDED.passenger_key, EXCLUDED.flight_key, EXCLUDED.ticket_price,
           EXCLUDED.taxes, EXCLUDED.baggage_fees, EXCLUDED.total_amount, EXCLUDED.passenger_found);
END;
$procedure$;

CREATE OR REPLACE PROCEDURE quarantine.load_invalid_corporate_sales()
LANGUAGE plpgsql
AS $procedure$
BEGIN
    INSERT INTO quarantine.corporate_sales (
        transaction_id, date_key, passenger_key, flight_key,
        ticket_price, taxes, baggage_fees, total_amount, rejection_reason,
        batch_id, source_file, source_row_no
    )
    SELECT DISTINCT ON (i.transaction_id, i.date_key, i.passenger_key, i.flight_key, i.ticket_price,
                        i.taxes, i.baggage_fees, i.total_amount, i.rejection_reason)
        i.transaction_id, i.date_key, i.passenger_key, i.flight_key,
        i.ticket_price, i.taxes, i.baggage_fees, i.total_amount, i.rejection_reason,
        i.batch_id, i.source_file, i.source_row_no
    FROM quarantine.get_invalid_corporate_sales() i
    WHERE NOT EXISTS (
        SELECT 1 FROM quarantine.corporate_sales q
        WHERE q.resolved_at IS NULL
          AND q.transaction_id   IS NOT DISTINCT FROM i.transaction_id
          AND q.date_key         IS NOT DISTINCT FROM i.date_key
          AND q.passenger_key    IS NOT DISTINCT FROM i.passenger_key
          AND q.flight_key       IS NOT DISTINCT FROM i.flight_key
          AND q.ticket_price     IS NOT DISTINCT FROM i.ticket_price
          AND q.taxes            IS NOT DISTINCT FROM i.taxes
          AND q.baggage_fees     IS NOT DISTINCT FROM i.baggage_fees
          AND q.total_amount     IS NOT DISTINCT FROM i.total_amount
          AND q.rejection_reason =                    i.rejection_reason
    )
    ORDER BY i.transaction_id, i.date_key, i.passenger_key, i.flight_key, i.ticket_price,
             i.taxes, i.baggage_fees, i.total_amount, i.rejection_reason, i.batch_id, i.source_row_no;

    UPDATE quarantine.corporate_sales q
    SET resolved_at = now()
    WHERE q.resolved_at IS NULL
      AND NOT EXISTS (
        SELECT 1 FROM quarantine.get_invalid_corporate_sales() i
        WHERE q.transaction_id   IS NOT DISTINCT FROM i.transaction_id
          AND q.date_key         IS NOT DISTINCT FROM i.date_key
          AND q.passenger_key    IS NOT DISTINCT FROM i.passenger_key
          AND q.flight_key       IS NOT DISTINCT FROM i.flight_key
          AND q.ticket_price     IS NOT DISTINCT FROM i.ticket_price
          AND q.taxes            IS NOT DISTINCT FROM i.taxes
          AND q.baggage_fees     IS NOT DISTINCT FROM i.baggage_fees
          AND q.total_amount     IS NOT DISTINCT FROM i.total_amount
          AND q.rejection_reason =                    i.rejection_reason
    );

    -- A row that was clean before but fails now leaves Silver (it is safely in quarantine above)
    DELETE FROM silver.corporate_sales_clean c
    WHERE c.transaction_id IN (
        SELECT transaction_id FROM quarantine.get_invalid_corporate_sales() WHERE transaction_id IS NOT NULL
    );
END;
$procedure$;


-- =====================================================
-- 6. Travel agency sales
-- =====================================================
CREATE FUNCTION silver.parse_travel_agency_sales()
RETURNS TABLE (
    raw_transaction_id   text,
    raw_transaction_date text,
    raw_passenger_id     text,
    raw_flight_id        text,
    raw_ticket_price     text,
    raw_taxes            text,
    raw_baggage_fees     text,
    raw_total_amount     text,
    transaction_id       bigint,
    transaction_date     date,
    passenger_id         text,
    flight_id            text,
    ticket_price         numeric,
    taxes                numeric,
    baggage_fees         numeric,
    total_amount         numeric,
    rejection_reason     text,
    batch_id             bigint,
    source_file          text,
    source_row_no        integer
)
LANGUAGE sql
STABLE
AS $function$
    -- Layer 1: trim text, treat blank/'NULL'/'N/A' as missing,
    --          and remove '$' and ',' from money.
    WITH stripped AS (
        SELECT
            b."TransactionID"   AS raw_transaction_id,
            b."TransactionDate" AS raw_transaction_date,
            b."PassengerID"     AS raw_passenger_id,
            b."FlightID"        AS raw_flight_id,
            b."TicketPrice"     AS raw_ticket_price,
            b."Taxes"           AS raw_taxes,
            b."BaggageFees"     AS raw_baggage_fees,
            b."TotalAmount"     AS raw_total_amount,
            b.batch_id, b.source_file, b.source_row_no,

            TRIM(b."TransactionID")   AS tid_text,
            TRIM(b."TransactionDate") AS tdate_text,

            CASE WHEN UPPER(COALESCE(TRIM(b."PassengerID"), '')) IN ('', 'NULL', 'N/A') THEN NULL
                 ELSE UPPER(TRIM(b."PassengerID")) END AS pid_text,

            CASE WHEN UPPER(COALESCE(TRIM(b."FlightID"), '')) IN ('', 'NULL', 'N/A') THEN NULL
                 ELSE UPPER(TRIM(b."FlightID")) END AS fid,

            REPLACE(REPLACE(TRIM(b."TicketPrice"), '$', ''), ',', '') AS tp_text,
            REPLACE(REPLACE(TRIM(b."Taxes"),       '$', ''), ',', '') AS tx_text,
            REPLACE(REPLACE(TRIM(b."BaggageFees"), '$', ''), ',', '') AS bf_text,
            REPLACE(REPLACE(TRIM(b."TotalAmount"), '$', ''), ',', '') AS ta_text
        FROM bronze.travel_agency_sales b
    ),

    -- Layer 2: convert text into real types.
    -- The regex check runs first so a bad value becomes NULL, not an error.
    parsed AS (
        SELECT
            s.*,
            CASE WHEN s.tid_text ~ '^\d{1,18}$' THEN s.tid_text::BIGINT END   AS tid,
            -- Slash dates are MM/DD/YYYY: in the source no first part is above 12,
            -- while 29 second parts are.
            silver.safe_to_date(s.tdate_text)                                  AS tdate,
            CASE WHEN s.pid_text ~ '^P[0-9]+$'
                 THEN silver.normalize_passenger_key(s.pid_text)
                 ELSE s.pid_text END                                           AS pid,
            CASE WHEN s.tp_text ~ '^\d{1,10}(\.\d{1,2})?$' THEN s.tp_text::NUMERIC(12,2) END AS tp,
            CASE WHEN s.tx_text ~ '^\d{1,10}(\.\d{1,2})?$' THEN s.tx_text::NUMERIC(12,2) END AS tx,
            CASE WHEN s.bf_text ~ '^\d{1,10}(\.\d{1,2})?$' THEN s.bf_text::NUMERIC(12,2) END AS bf,
            CASE WHEN s.ta_text ~ '^\d{1,10}(\.\d{1,2})?$' THEN s.ta_text::NUMERIC(12,2) END AS ta
        FROM stripped s
    ),

    -- Layer 3: same transaction id with different parsed values
    counted AS (
        SELECT
            p.*,
            COUNT(*) OVER (PARTITION BY p.tid) AS id_count,
            COUNT(*) OVER (PARTITION BY p.tid, p.tdate, p.pid, p.fid, p.tp, p.tx, p.bf, p.ta) AS same_count
        FROM parsed p
    )

    -- Layer 4: build the rejection reason.
    -- CONCAT_WS joins every failed rule with '; ' and skips the NULLs.
    -- NULLIF turns "no failures" ('') back into NULL.
    SELECT
        p.raw_transaction_id,
        p.raw_transaction_date,
        p.raw_passenger_id,
        p.raw_flight_id,
        p.raw_ticket_price,
        p.raw_taxes,
        p.raw_baggage_fees,
        p.raw_total_amount,

        p.tid   AS transaction_id,
        p.tdate AS transaction_date,
        p.pid   AS passenger_id,
        p.fid   AS flight_id,
        p.tp    AS ticket_price,
        p.tx    AS taxes,
        p.bf    AS baggage_fees,
        p.ta    AS total_amount,

        NULLIF(CONCAT_WS('; ',
            CASE WHEN p.tid   IS NULL THEN 'Invalid or missing TransactionID' END,
            CASE WHEN p.tdate IS NULL THEN 'Invalid or unreadable TransactionDate' END,
            CASE WHEN p.pid   IS NULL THEN 'Missing PassengerID'
                 WHEN p.pid !~ '^P[0-9]+$' THEN 'Invalid PassengerID format' END,
            CASE WHEN p.fid   IS NULL THEN 'Missing FlightID' END,
            CASE WHEN p.tp    IS NULL THEN 'Invalid TicketPrice' END,
            CASE WHEN p.tx    IS NULL THEN 'Invalid Taxes' END,
            CASE WHEN p.bf    IS NULL THEN 'Invalid BaggageFees' END,
            CASE WHEN p.ta    IS NULL THEN 'Invalid TotalAmount' END,

            -- Only check the math when all four amounts are valid numbers
            CASE WHEN p.tp IS NOT NULL AND p.tx IS NOT NULL
                  AND p.bf IS NOT NULL AND p.ta IS NOT NULL
                  AND p.tp + p.tx + p.bf <> p.ta
                 THEN 'TotalAmount does not equal TicketPrice + Taxes + BaggageFees' END,

            -- Flight must exist in Silver flights
            CASE WHEN p.fid IS NOT NULL
                  AND NOT EXISTS (SELECT 1 FROM silver.flights_clean f WHERE f.flight_key = p.fid)
                 THEN 'FlightID not found in silver.flights_clean' END,

            -- Previously DISTINCT ON kept one copy silently
            CASE WHEN p.tid IS NOT NULL AND p.id_count > p.same_count
                 THEN 'Duplicate TransactionID with conflicting values' END
        ), '') AS rejection_reason,

        p.batch_id, p.source_file, p.source_row_no

    FROM counted p;
$function$;

CREATE FUNCTION silver.get_clean_travel_agency_sales()
RETURNS TABLE (
    transaction_id   bigint,
    transaction_date date,
    passenger_id     text,
    flight_id        text,
    ticket_price     numeric,
    taxes            numeric,
    baggage_fees     numeric,
    total_amount     numeric,
    batch_id         bigint,
    source_file      text,
    source_row_no    integer
)
LANGUAGE sql
STABLE
AS $function$
    -- Exact duplicates collapse to one (latest batch); conflicting ones are rejected above
    SELECT DISTINCT ON (p.transaction_id)
        p.transaction_id, p.transaction_date, p.passenger_id, p.flight_id,
        p.ticket_price, p.taxes, p.baggage_fees, p.total_amount,
        p.batch_id, p.source_file, p.source_row_no
    FROM silver.parse_travel_agency_sales() p
    WHERE p.rejection_reason IS NULL
    ORDER BY p.transaction_id, p.batch_id DESC, p.source_row_no;
$function$;

CREATE FUNCTION quarantine.get_invalid_travel_agency_sales()
RETURNS TABLE (
    transaction_id   text,
    transaction_date text,
    passenger_id     text,
    flight_id        text,
    ticket_price     text,
    taxes            text,
    baggage_fees     text,
    total_amount     text,
    rejection_reason text,
    batch_id         bigint,
    source_file      text,
    source_row_no    integer
)
LANGUAGE sql
STABLE
AS $function$
    -- Raw values, as in the file, so the row can be fixed at the source
    SELECT
        p.raw_transaction_id, p.raw_transaction_date, p.raw_passenger_id, p.raw_flight_id,
        p.raw_ticket_price, p.raw_taxes, p.raw_baggage_fees, p.raw_total_amount,
        p.rejection_reason,
        p.batch_id, p.source_file, p.source_row_no
    FROM silver.parse_travel_agency_sales() p
    WHERE p.rejection_reason IS NOT NULL;
$function$;

CREATE OR REPLACE PROCEDURE silver.load_travel_agency_sales()
LANGUAGE plpgsql
AS $procedure$
BEGIN
    INSERT INTO silver.travel_agency_sales_clean (
        transaction_id, transaction_date, passenger_id, flight_id,
        ticket_price, taxes, baggage_fees, total_amount,
        batch_id, source_file, source_row_no
    )
    SELECT
        transaction_id, transaction_date, passenger_id, flight_id,
        ticket_price, taxes, baggage_fees, total_amount,
        batch_id, source_file, source_row_no
    FROM silver.get_clean_travel_agency_sales()

    ON CONFLICT (transaction_id)
    DO UPDATE SET
        transaction_date = EXCLUDED.transaction_date,
        passenger_id     = EXCLUDED.passenger_id,
        flight_id        = EXCLUDED.flight_id,
        ticket_price     = EXCLUDED.ticket_price,
        taxes            = EXCLUDED.taxes,
        baggage_fees     = EXCLUDED.baggage_fees,
        total_amount     = EXCLUDED.total_amount,
        batch_id         = EXCLUDED.batch_id,
        source_file      = EXCLUDED.source_file,
        source_row_no    = EXCLUDED.source_row_no

    WHERE (silver.travel_agency_sales_clean.transaction_date, silver.travel_agency_sales_clean.passenger_id,
           silver.travel_agency_sales_clean.flight_id,        silver.travel_agency_sales_clean.ticket_price,
           silver.travel_agency_sales_clean.taxes,            silver.travel_agency_sales_clean.baggage_fees,
           silver.travel_agency_sales_clean.total_amount)
          IS DISTINCT FROM
          (EXCLUDED.transaction_date, EXCLUDED.passenger_id, EXCLUDED.flight_id, EXCLUDED.ticket_price,
           EXCLUDED.taxes, EXCLUDED.baggage_fees, EXCLUDED.total_amount);
END;
$procedure$;

CREATE OR REPLACE PROCEDURE quarantine.load_invalid_travel_agency_sales()
LANGUAGE plpgsql
AS $procedure$
BEGIN
    INSERT INTO quarantine.travel_agency_sales (
        transaction_id, transaction_date, passenger_id, flight_id,
        ticket_price, taxes, baggage_fees, total_amount, rejection_reason,
        batch_id, source_file, source_row_no
    )
    SELECT DISTINCT ON (i.transaction_id, i.transaction_date, i.passenger_id, i.flight_id, i.ticket_price,
                        i.taxes, i.baggage_fees, i.total_amount, i.rejection_reason)
        i.transaction_id, i.transaction_date, i.passenger_id, i.flight_id,
        i.ticket_price, i.taxes, i.baggage_fees, i.total_amount, i.rejection_reason,
        i.batch_id, i.source_file, i.source_row_no
    FROM quarantine.get_invalid_travel_agency_sales() i
    WHERE NOT EXISTS (
        SELECT 1 FROM quarantine.travel_agency_sales q
        WHERE q.resolved_at IS NULL
          AND q.transaction_id   IS NOT DISTINCT FROM i.transaction_id
          AND q.transaction_date IS NOT DISTINCT FROM i.transaction_date
          AND q.passenger_id     IS NOT DISTINCT FROM i.passenger_id
          AND q.flight_id        IS NOT DISTINCT FROM i.flight_id
          AND q.ticket_price     IS NOT DISTINCT FROM i.ticket_price
          AND q.taxes            IS NOT DISTINCT FROM i.taxes
          AND q.baggage_fees     IS NOT DISTINCT FROM i.baggage_fees
          AND q.total_amount     IS NOT DISTINCT FROM i.total_amount
          AND q.rejection_reason =                    i.rejection_reason
    )
    ORDER BY i.transaction_id, i.transaction_date, i.passenger_id, i.flight_id, i.ticket_price,
             i.taxes, i.baggage_fees, i.total_amount, i.rejection_reason, i.batch_id, i.source_row_no;

    UPDATE quarantine.travel_agency_sales q
    SET resolved_at = now()
    WHERE q.resolved_at IS NULL
      AND NOT EXISTS (
        SELECT 1 FROM quarantine.get_invalid_travel_agency_sales() i
        WHERE q.transaction_id   IS NOT DISTINCT FROM i.transaction_id
          AND q.transaction_date IS NOT DISTINCT FROM i.transaction_date
          AND q.passenger_id     IS NOT DISTINCT FROM i.passenger_id
          AND q.flight_id        IS NOT DISTINCT FROM i.flight_id
          AND q.ticket_price     IS NOT DISTINCT FROM i.ticket_price
          AND q.taxes            IS NOT DISTINCT FROM i.taxes
          AND q.baggage_fees     IS NOT DISTINCT FROM i.baggage_fees
          AND q.total_amount     IS NOT DISTINCT FROM i.total_amount
          AND q.rejection_reason =                    i.rejection_reason
    );

    -- A row that was clean before but fails now leaves Silver
    DELETE FROM silver.travel_agency_sales_clean c
    WHERE c.transaction_id IN (
        SELECT p.transaction_id FROM silver.parse_travel_agency_sales() p
        WHERE p.rejection_reason IS NOT NULL AND p.transaction_id IS NOT NULL
    );
END;
$procedure$;


-- =====================================================
-- 8. Constraints and row-level security
-- =====================================================
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'flights_clean_origin_airport_fk') THEN
        ALTER TABLE silver.flights_clean
            ADD CONSTRAINT flights_clean_origin_airport_fk
            FOREIGN KEY (origin_airport_key) REFERENCES silver.airports_clean (airport_key);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'flights_clean_destination_airport_fk') THEN
        ALTER TABLE silver.flights_clean
            ADD CONSTRAINT flights_clean_destination_airport_fk
            FOREIGN KEY (destination_airport_key) REFERENCES silver.airports_clean (airport_key);
    END IF;
END $$;

-- No policies: API roles (anon, authenticated) get nothing; the owner (postgres) is unaffected.
ALTER TABLE silver.airlines_clean            ENABLE ROW LEVEL SECURITY;
ALTER TABLE silver.airports_clean            ENABLE ROW LEVEL SECURITY;
ALTER TABLE silver.flights_clean             ENABLE ROW LEVEL SECURITY;
ALTER TABLE silver.passengers_clean          ENABLE ROW LEVEL SECURITY;
ALTER TABLE silver.corporate_sales_clean     ENABLE ROW LEVEL SECURITY;
ALTER TABLE silver.travel_agency_sales_clean ENABLE ROW LEVEL SECURITY;
ALTER TABLE quarantine.airlines              ENABLE ROW LEVEL SECURITY;
ALTER TABLE quarantine.flights               ENABLE ROW LEVEL SECURITY;
ALTER TABLE quarantine.passengers            ENABLE ROW LEVEL SECURITY;
ALTER TABLE quarantine.corporate_sales       ENABLE ROW LEVEL SECURITY;
ALTER TABLE quarantine.travel_agency_sales   ENABLE ROW LEVEL SECURITY;


-- =====================================================
-- Run every load in dependency order
-- =====================================================
CALL silver.load_airports();
CALL silver.load_airlines();
CALL quarantine.load_invalid_airlines();
CALL silver.load_flights();
CALL quarantine.load_invalid_flights();
CALL silver.load_passengers();
CALL quarantine.load_invalid_passengers();
CALL silver.load_corporate_sales();
CALL quarantine.load_invalid_corporate_sales();
CALL silver.load_travel_agency_sales();
CALL quarantine.load_invalid_travel_agency_sales();


-- One-time: Silver rows whose values didn't change weren't touched by the loads above,
-- so give them the lineage of the bronze row they came from.
UPDATE silver.airports_clean c
SET batch_id = g.batch_id, source_file = g.source_file, source_row_no = g.source_row_no
FROM silver.get_clean_airports() g
WHERE c.airport_key = g.airport_key AND c.batch_id IS NULL;

UPDATE silver.airlines_clean c
SET batch_id = g.batch_id, source_file = g.source_file, source_row_no = g.source_row_no
FROM silver.get_clean_airlines() g
WHERE c.airline_key = g.airline_key AND c.batch_id IS NULL;

UPDATE silver.flights_clean c
SET batch_id = g.batch_id, source_file = g.source_file, source_row_no = g.source_row_no
FROM silver.get_clean_flights() g
WHERE c.flight_key = g.flight_key AND c.batch_id IS NULL;

UPDATE silver.passengers_clean c
SET batch_id = g.batch_id, source_file = g.source_file, source_row_no = g.source_row_no
FROM silver.get_clean_passengers() g
WHERE c.passenger_key = g.passenger_key AND c.batch_id IS NULL;

UPDATE silver.corporate_sales_clean c
SET batch_id = g.batch_id, source_file = g.source_file, source_row_no = g.source_row_no
FROM silver.get_clean_corporate_sales() g
WHERE c.transaction_id = g.transaction_id AND c.batch_id IS NULL;

UPDATE silver.travel_agency_sales_clean c
SET batch_id = g.batch_id, source_file = g.source_file, source_row_no = g.source_row_no
FROM silver.get_clean_travel_agency_sales() g
WHERE c.transaction_id = g.transaction_id AND c.batch_id IS NULL;

COMMIT;
