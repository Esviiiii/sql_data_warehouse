-- =====================================================
-- FIX: zero-padded passenger keys in silver.passengers_clean
--
-- bronze.passengers mixes two formats: P1001 .. P3622 and P03623 .. P03822.
-- Silver standardises every key to 'P' + number with no leading zeros (P03623 -> P3623).
-- Checked before applying: no two keys collide once the zeros are removed.
--
-- Run order (unchanged):
--   CALL silver.load_passengers();
-- =====================================================

BEGIN;

-- -----------------------------------------------------
-- Reusable: 'P03623' -> 'P3623'. Expects a key that already matches ^P[0-9]+$.
-- (Sales tables can use this too, so their keys match passengers.)
-- -----------------------------------------------------
CREATE OR REPLACE FUNCTION silver.normalize_passenger_key(p_key text)
RETURNS text
LANGUAGE sql
IMMUTABLE PARALLEL SAFE
AS $function$
    SELECT 'P' || COALESCE(NULLIF(LTRIM(SUBSTR(UPPER(BTRIM(p_key)), 2), '0'), ''), '0');
$function$;


-- -----------------------------------------------------
-- Clean rows: same rules as before, plus key normalisation.
-- DISTINCT ON guards the UPSERT: if P1234 and P01234 ever both arrive,
-- the unpadded row wins instead of load_passengers() failing.
-- -----------------------------------------------------
CREATE OR REPLACE FUNCTION silver.get_clean_passengers()
RETURNS TABLE (passenger_key text, full_name text, email text, loyalty_status text)
LANGUAGE sql
AS $function$
    SELECT DISTINCT ON (silver.normalize_passenger_key("PassengerKey"))
        silver.normalize_passenger_key("PassengerKey") AS passenger_key,
        TRIM("FullName")      AS full_name,
        TRIM("Email")         AS email,
        TRIM("LoyaltyStatus") AS loyalty_status

    FROM bronze.passengers

    WHERE
        -- Passenger key must be P followed by digits
        "PassengerKey" IS NOT NULL
        AND TRIM("PassengerKey") ~ '^P[0-9]+$'

        -- Required fields must not be empty or NULL
        AND NULLIF(TRIM("FullName"), '') IS NOT NULL
        AND NULLIF(TRIM("Email"), '') IS NOT NULL
        AND NULLIF(TRIM("LoyaltyStatus"), '') IS NOT NULL

        -- Exclude the accidental column header
        AND TRIM("LoyaltyStatus") <> 'LoyaltyStatus'

    ORDER BY
        silver.normalize_passenger_key("PassengerKey"),
        (TRIM("PassengerKey") = silver.normalize_passenger_key("PassengerKey")) DESC;
$function$;


-- -----------------------------------------------------
-- One-time: rewrite the keys already in Silver (otherwise the next load
-- would insert P3623 next to the old P03623).
-- -----------------------------------------------------
UPDATE silver.passengers_clean
SET passenger_key = silver.normalize_passenger_key(passenger_key)
WHERE passenger_key <> silver.normalize_passenger_key(passenger_key);

COMMIT;
