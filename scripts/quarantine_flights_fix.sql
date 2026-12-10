-- =====================================================
-- FIX: flight quarantine can't catch new bad flights
--
-- Before: quarantine.get_invalid_flights() read from silver.flights_clean.
-- silver.get_clean_flights() already keeps bad flights out of that table,
-- so the quarantine check never saw them (and never checked missing fields).
--
-- After: it reads bronze.flights with the same cleaning as
-- silver.get_clean_flights(), so every bronze row is either clean or quarantined.
--
-- Run order (unchanged):
--   CALL silver.load_flights();
--   CALL quarantine.load_invalid_flights();
-- =====================================================


-- -----------------------------------------------------
-- Invalid rows: every bronze flight that get_clean_flights() rejects, with the reason.
-- Same signature as before, so CREATE OR REPLACE is enough.
-- -----------------------------------------------------
CREATE OR REPLACE FUNCTION quarantine.get_invalid_flights()
RETURNS TABLE (
    flight_key              text,
    origin_airport_key      text,
    destination_airport_key text,
    aircraft_type           text,
    rejection_reason        text
)
LANGUAGE sql
STABLE
AS $function$

    WITH src AS (
        -- Same cleaning as silver.get_clean_flights()
        SELECT
            NULLIF(TRIM(f."FlightKey"), '')                     AS flight_key,
            NULLIF(UPPER(TRIM(f."OriginAirportKey")), '')       AS origin_airport_key,
            NULLIF(UPPER(TRIM(f."DestinationAirportKey")), '')  AS destination_airport_key,
            NULLIF(TRIM(f."AircraftType"), '')                  AS aircraft_type
        FROM bronze.flights f
    ),
    checked AS (
        SELECT
            s.*,
            NULLIF(CONCAT_WS('; ',
                CASE WHEN s.flight_key    IS NULL THEN 'Missing flight key' END,
                CASE WHEN s.aircraft_type IS NULL THEN 'Missing aircraft type' END,
                CASE WHEN s.origin_airport_key IS NULL THEN 'Missing origin airport'
                     WHEN NOT EXISTS (SELECT 1 FROM silver.airports_clean a
                                      WHERE a.airport_key = s.origin_airport_key)
                     THEN 'Origin airport not found' END,
                CASE WHEN s.destination_airport_key IS NULL THEN 'Missing destination airport'
                     WHEN NOT EXISTS (SELECT 1 FROM silver.airports_clean a
                                      WHERE a.airport_key = s.destination_airport_key)
                     THEN 'Destination airport not found' END
            ), '') AS rejection_reason
        FROM src s
    )
    SELECT c.flight_key, c.origin_airport_key, c.destination_airport_key,
           c.aircraft_type, c.rejection_reason
    FROM checked c
    WHERE c.rejection_reason IS NOT NULL;

$function$;


-- -----------------------------------------------------
-- Load quarantine (no repeats), then remove now-invalid flights from Silver
-- -----------------------------------------------------
CREATE OR REPLACE PROCEDURE quarantine.load_invalid_flights()
LANGUAGE plpgsql
AS $procedure$
BEGIN

    INSERT INTO quarantine.flights (
        flight_key, origin_airport_key, destination_airport_key,
        aircraft_type, rejection_reason
    )
    SELECT DISTINCT
        invalid.flight_key, invalid.origin_airport_key, invalid.destination_airport_key,
        invalid.aircraft_type, invalid.rejection_reason
    FROM quarantine.get_invalid_flights() invalid
    -- NULL-safe, so rows with a missing key aren't re-inserted on every run
    WHERE NOT EXISTS (
        SELECT 1
        FROM quarantine.flights existing
        WHERE existing.flight_key              IS NOT DISTINCT FROM invalid.flight_key
          AND existing.origin_airport_key      IS NOT DISTINCT FROM invalid.origin_airport_key
          AND existing.destination_airport_key IS NOT DISTINCT FROM invalid.destination_airport_key
          AND existing.aircraft_type           IS NOT DISTINCT FROM invalid.aircraft_type
    );

    -- A flight that was clean before but fails now leaves Silver
    -- (it is safely in quarantine above). Same pattern as corporate sales.
    DELETE FROM silver.flights_clean c
    WHERE c.flight_key IN (
        SELECT flight_key FROM quarantine.get_invalid_flights() WHERE flight_key IS NOT NULL
    );

END;
$procedure$;
