# Airlines Data Cleaning and Validation Rules

## 1. Objective

This document describes the cleaning, standardization, and validation procedures applied to the Airlines dataset when transforming records from the Bronze layer into the Silver layer.

The objective is to improve data consistency, accuracy, and reliability while preserving valid source information.

## 2. Source and Target

| Attribute | Value |
|---|---|
| Source Table | `bronze.airlines` |
| Target Table | `silver.airlines_clean` |
| Transformation Method | CTAS |
| Current Records | 39 |

## 3. Cleaning Rules Applied

### Rule 1: Remove Leading and Trailing Whitespace

**Columns:** `airline_name`, `alliance`

Leading and trailing spaces are removed using PostgreSQL's `TRIM()` function.

Example:

```sql
TRIM(airline_name)
TRIM(alliance)
```

**Purpose:** Prevent inconsistent values caused by unnecessary spaces.

### Rule 2: Standardize Airline Alliance Names

The alliance value `Skyteam` was standardized to `SkyTeam`.

**Purpose:** Maintain consistent naming conventions.

### Rule 3: Preserve Missing Alliance Values

Fourteen records have NULL alliance values.

These values were retained because the source Bronze dataset also contains NULL values.

**Purpose:** Avoid introducing unsupported or fabricated information.

### Rule 4: Enforce Required Fields

The following columns were configured as NOT NULL:

- `airline_key`
- `airline_name`

The `airline_key` column was also configured as the table's PRIMARY KEY.

**Purpose:** Ensure that every airline record has a valid identifier and name.

## 4. Data Quality Validation

The following checks were performed:

| Validation | Expected Result | Actual Result |
|---|---:|---:|
| Total Records | 39 | 39 |
| Unique Airline Keys | 39 | 39 |
| Missing Airline Keys | 0 | 0 |
| Invalid Airline Names | 0 | 0 |
| Missing Alliance Values | 14 | 14 |
| Nonstandard Alliance Values | 0 | 0 |

**Validation Outcome:** All current validation checks passed.

## 5. SQL Constraints

The following constraints were applied:

```sql
ALTER TABLE silver.airlines_clean
ALTER COLUMN airline_key SET NOT NULL;

ALTER TABLE silver.airlines_clean
ALTER COLUMN airline_name SET NOT NULL;
```

Primary key:

```sql
ALTER TABLE silver.airlines_clean
ADD CONSTRAINT airlines_clean_pkey
PRIMARY KEY (airline_key);
```

## 6. Validation Query

The following query was used for the final validation:

```sql
SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT airline_key) AS unique_airline_keys,
    COUNT(*) FILTER (
        WHERE airline_key IS NULL
    ) AS null_keys,
    COUNT(*) FILTER (
        WHERE airline_name IS NULL
           OR TRIM(airline_name) = ''
    ) AS invalid_names,
    COUNT(*) FILTER (
        WHERE alliance IS NULL
    ) AS missing_alliances,
    COUNT(*) FILTER (
        WHERE alliance NOT IN (
            'Star Alliance',
            'Oneworld',
            'SkyTeam'
        )
    ) AS nonstandard_alliances
FROM silver.airlines_clean;
```

## 7. Known Limitations

- Validation currently covers the existing 39 records.
- Automated Bronze-to-Silver processing has not yet been implemented.
- Future records still require automated validation and duplicate handling.
- Audit logging and error handling are pending implementation.
- Future incoming records must undergo the same cleaning and validation rules.

## 8. Current Implementation Status

**Completed:**
- Initial Silver table creation.
- Whitespace trimming and alliance standardization.
- Primary key and NOT NULL constraints.
- Current data quality validation.

**Pending:**
- Reusable validation functions.
- Audit and error logging.
- Automated loading procedures.
- Duplicate handling.
- Testing with new incoming records.

---

*This document records the current implementation and validation results of the Airlines Silver dataset.*
