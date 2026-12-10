-- =====================================================
-- SILVER: CORPORATE SALES
-- Source:     bronze.corporate_sales
-- Target:     silver.corporate_sales_clean
-- Quarantine: quarantine.corporate_sales
--
-- Run order:
--   CALL silver.load_corporate_sales();
--   CALL quarantine.load_invalid_corporate_sales();
--
-- Rules: see docs/data-cleaning/corporate-sales-cleaning-rules.md
-- =====================================================


-- -----------------------------------------------------
-- Tables
-- -----------------------------------------------------
CREATE TABLE IF NOT EXISTS silver.corporate_sales_clean (
    transaction_id   integer PRIMARY KEY,
    date_key         integer       NOT NULL,
    sale_date        date          NOT NULL,
    passenger_key    text          NOT NULL,
    flight_key       text          NOT NULL,
    ticket_price     numeric(12,2) NOT NULL,
    taxes            numeric(12,2) NOT NULL,
    baggage_fees     numeric(12,2) NOT NULL,
    total_amount     numeric(12,2) NOT NULL,
    -- FALSE = passenger key is well-formed but not (yet) in silver.passengers_clean.
    -- Kept so revenue isn't lost; Gold maps these to an 'Unknown passenger' member.
    passenger_found  boolean       NOT NULL
);

CREATE TABLE IF NOT EXISTS quarantine.corporate_sales (
    quarantine_id    bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    transaction_id   integer,
    date_key         integer,
    passenger_key    text,
    flight_key       text,
    ticket_price     numeric,
    taxes            numeric,
    baggage_fees     numeric,
    total_amount     numeric,
    rejection_reason text        NOT NULL,
    quarantined_at   timestamptz NOT NULL DEFAULT now()
);

-- No policies: API roles (anon, authenticated) get nothing; the owner (postgres) is unaffected.
ALTER TABLE silver.corporate_sales_clean ENABLE ROW LEVEL SECURITY;
ALTER TABLE quarantine.corporate_sales   ENABLE ROW LEVEL SECURITY;


-- -----------------------------------------------------
-- Validation: every bronze row with its rejection reason (NULL = valid).
-- get_clean_* and get_invalid_* both read from here so the rules live in one place.
-- -----------------------------------------------------
CREATE OR REPLACE FUNCTION silver.validate_corporate_sales()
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
    rejection_reason text
)
LANGUAGE sql
AS $function$

    WITH src AS (
        SELECT
            s.transactionid                   AS transaction_id,
            s.datekey                         AS date_key,
            UPPER(silver.clean_text(s.passengerkey)) AS passenger_key,
            UPPER(silver.clean_text(s.flightkey))    AS flight_key,
            s.ticketprice                     AS ticket_price,
            s.taxes                           AS taxes,
            s.baggagefees                     AS baggage_fees,
            s.totalamount                     AS total_amount,
            -- Same transaction id appearing with different values
            COUNT(*) OVER (PARTITION BY s.transactionid) AS id_count,
            COUNT(*) OVER (PARTITION BY s.transactionid, s.datekey, s.passengerkey, s.flightkey,
                                        s.ticketprice, s.taxes, s.baggagefees, s.totalamount) AS same_count,
            ROW_NUMBER() OVER (PARTITION BY s.transactionid ORDER BY s.datekey) AS rn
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
        EXISTS (SELECT 1 FROM silver.passengers_clean p WHERE p.passenger_key = d.passenger_key) AS passenger_found,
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
        ), '') AS rejection_reason
    FROM dated d
    -- Exact duplicate rows collapse to one
    WHERE d.rn = 1 OR d.id_count > d.same_count;

$function$;


-- -----------------------------------------------------
-- Clean rows
-- -----------------------------------------------------
CREATE OR REPLACE FUNCTION silver.get_clean_corporate_sales()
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
    passenger_found  boolean
)
LANGUAGE sql
AS $function$
    SELECT
        v.transaction_id, v.date_key, v.sale_date, v.passenger_key, v.flight_key,
        v.ticket_price, v.taxes, v.baggage_fees, v.total_amount, v.passenger_found
    FROM silver.validate_corporate_sales() v
    WHERE v.rejection_reason IS NULL;
$function$;


-- -----------------------------------------------------
-- Invalid rows
-- -----------------------------------------------------
CREATE OR REPLACE FUNCTION quarantine.get_invalid_corporate_sales()
RETURNS TABLE (
    transaction_id   integer,
    date_key         integer,
    passenger_key    text,
    flight_key       text,
    ticket_price     numeric,
    taxes            numeric,
    baggage_fees     numeric,
    total_amount     numeric,
    rejection_reason text
)
LANGUAGE sql
AS $function$
    SELECT
        v.transaction_id, v.date_key, v.passenger_key, v.flight_key,
        v.ticket_price, v.taxes, v.baggage_fees, v.total_amount, v.rejection_reason
    FROM silver.validate_corporate_sales() v
    WHERE v.rejection_reason IS NOT NULL;
$function$;


-- -----------------------------------------------------
-- Load Silver (UPSERT)
-- -----------------------------------------------------
CREATE OR REPLACE PROCEDURE silver.load_corporate_sales()
LANGUAGE plpgsql
AS $procedure$
BEGIN
    INSERT INTO silver.corporate_sales_clean (
        transaction_id, date_key, sale_date, passenger_key, flight_key,
        ticket_price, taxes, baggage_fees, total_amount, passenger_found
    )
    SELECT
        transaction_id, date_key, sale_date, passenger_key, flight_key,
        ticket_price, taxes, baggage_fees, total_amount, passenger_found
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
        passenger_found = EXCLUDED.passenger_found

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


-- -----------------------------------------------------
-- Load Quarantine (no repeats per transaction id)
-- -----------------------------------------------------
CREATE OR REPLACE PROCEDURE quarantine.load_invalid_corporate_sales()
LANGUAGE plpgsql
AS $procedure$
BEGIN
    INSERT INTO quarantine.corporate_sales (
        transaction_id, date_key, passenger_key, flight_key,
        ticket_price, taxes, baggage_fees, total_amount, rejection_reason
    )
    SELECT
        invalid.transaction_id, invalid.date_key, invalid.passenger_key, invalid.flight_key,
        invalid.ticket_price, invalid.taxes, invalid.baggage_fees, invalid.total_amount,
        invalid.rejection_reason
    FROM quarantine.get_invalid_corporate_sales() invalid
    WHERE NOT EXISTS (
        SELECT 1
        FROM quarantine.corporate_sales existing
        WHERE existing.transaction_id IS NOT DISTINCT FROM invalid.transaction_id
    );

    -- A row that was clean before but fails now leaves Silver (it is safely in quarantine above)
    DELETE FROM silver.corporate_sales_clean c
    WHERE c.transaction_id IN (SELECT transaction_id FROM quarantine.get_invalid_corporate_sales());
END;
$procedure$;
