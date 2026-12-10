-- =====================================================
-- SILVER: TRAVEL AGENCY SALES — passenger_found flag
-- Source:     bronze.travel_agency_sales
-- Target:     silver.travel_agency_sales_clean
--
-- Brings travel agency sales in line with silver.corporate_sales_clean:
-- a sale whose passenger is well-formed but not in silver.passengers_clean
-- is kept (revenue isn't lost) and flagged passenger_found = FALSE.
-- Gold maps those rows to an 'Unknown passenger' member.
--
-- Run order:
--   CALL silver.load_travel_agency_sales();
--   CALL quarantine.load_invalid_travel_agency_sales();
--
-- silver.parse_travel_agency_sales() and the quarantine routines are unchanged.
-- =====================================================


-- -----------------------------------------------------
-- Table: add the flag (existing rows are backfilled below)
-- -----------------------------------------------------
ALTER TABLE silver.travel_agency_sales_clean
    ADD COLUMN IF NOT EXISTS passenger_found boolean NOT NULL DEFAULT FALSE;

UPDATE silver.travel_agency_sales_clean t
SET passenger_found = EXISTS (
    SELECT 1 FROM silver.passengers_clean p WHERE p.passenger_key = t.passenger_id
);

-- No default, same as corporate_sales_clean: the load procedure always sets it.
ALTER TABLE silver.travel_agency_sales_clean
    ALTER COLUMN passenger_found DROP DEFAULT;


-- -----------------------------------------------------
-- Clean rows (return type changes, so drop and recreate)
-- -----------------------------------------------------
DROP FUNCTION IF EXISTS silver.get_clean_travel_agency_sales();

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
    passenger_found  boolean
)
LANGUAGE sql
STABLE
AS $function$

    SELECT DISTINCT ON (p.transaction_id)
        p.transaction_id,
        p.transaction_date,
        p.passenger_id,
        p.flight_id,
        p.ticket_price,
        p.taxes,
        p.baggage_fees,
        p.total_amount,
        EXISTS (
            SELECT 1 FROM silver.passengers_clean pc WHERE pc.passenger_key = p.passenger_id
        ) AS passenger_found

    FROM silver.parse_travel_agency_sales() p

    WHERE p.rejection_reason IS NULL

    ORDER BY p.transaction_id, p.transaction_date;

$function$;


-- -----------------------------------------------------
-- Load Silver (UPSERT)
-- -----------------------------------------------------
CREATE OR REPLACE PROCEDURE silver.load_travel_agency_sales()
LANGUAGE plpgsql
AS $procedure$
BEGIN

    INSERT INTO silver.travel_agency_sales_clean (
        transaction_id, transaction_date, passenger_id, flight_id,
        ticket_price, taxes, baggage_fees, total_amount, passenger_found
    )
    SELECT
        transaction_id, transaction_date, passenger_id, flight_id,
        ticket_price, taxes, baggage_fees, total_amount, passenger_found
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
        passenger_found  = EXCLUDED.passenger_found

    -- Update only when a value has changed (passenger_found flips once passengers arrive)
    WHERE (silver.travel_agency_sales_clean.transaction_date, silver.travel_agency_sales_clean.passenger_id,
           silver.travel_agency_sales_clean.flight_id,        silver.travel_agency_sales_clean.ticket_price,
           silver.travel_agency_sales_clean.taxes,            silver.travel_agency_sales_clean.baggage_fees,
           silver.travel_agency_sales_clean.total_amount,     silver.travel_agency_sales_clean.passenger_found)
          IS DISTINCT FROM
          (EXCLUDED.transaction_date, EXCLUDED.passenger_id, EXCLUDED.flight_id, EXCLUDED.ticket_price,
           EXCLUDED.taxes, EXCLUDED.baggage_fees, EXCLUDED.total_amount, EXCLUDED.passenger_found);

END;
$procedure$;
