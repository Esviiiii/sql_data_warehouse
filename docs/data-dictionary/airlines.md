# Airlines Data Dictionary

## 1. Dataset Overview

| Attribute | Description |
|---|---|
| Dataset | Airlines |
| Source Table | `bronze.airlines` |
| Target Table | `silver.airlines_clean` |
| Architecture Layer | Silver |
| Transformation Method | CREATE TABLE AS (CTAS) |
| Current Record Count | 39 |
| Primary Key | `airline_key` |

## 2. Source-to-Target Column Mapping

| Source Column | Target Column | Data Type | Transformation |
|---|---|---|---|
| `airline_key` | `airline_key` | TEXT | Direct mapping |
| `airline_name` | `airline_name` | TEXT | Trim leading and trailing whitespace |
| `alliance` | `alliance` | TEXT | Trim whitespace and standardize alliance names |

## 3. Column Definitions

| Column | Description | Nullable | Key |
|---|---|---|---|
| `airline_key` | Unique identifier assigned to an airline | No | Primary Key |
| `airline_name` | Official or recorded name of the airline | No | |
| `alliance` | Airline alliance membership | Yes | |

## 4. Data Cleaning Rules

1. Leading and trailing whitespace is removed from text values.
2. Alliance names are standardized for consistent representation.
3. `Skyteam` is standardized to `SkyTeam`.
4. Missing alliance values are preserved as NULL because the source also contains missing values.
5. Airline keys must be unique and cannot be NULL.
6. Airline names cannot be NULL or blank.

## 5. Data Quality Results

| Validation Check | Result |
|---|---:|
| Total Records | 39 |
| Unique Airline Keys | 39 |
| Missing Airline Keys | 0 |
| Invalid Airline Names | 0 |
| Missing Alliance Values | 14 |
| Nonstandard Alliance Values | 0 |

## 6. Database Constraints

- `airline_key` is the PRIMARY KEY.
- `airline_key` is NOT NULL.
- `airline_name` is NOT NULL.
- `alliance` allows NULL values.

## 7. Known Limitations

- The current validation covers the existing 39 records only.
- Automated Bronze-to-Silver loading has not yet been implemented.
- Future incoming records still require automated validation and duplicate handling.
- Data quality checks must be incorporated into the planned ingestion and transformation procedures.

## 8. Documentation Status

**Current Status:** Initial Silver transformation and data quality validation completed.

**Pending:**
- Reusable validation and audit logging.
- Automated loading procedure.
- Duplicate handling for future incoming records.
- Testing with new incoming records.

---

*This document describes the current implementation of the Airlines dataset in the Airline Data Warehouse.*




## Historical Tracking

### Audit History Table

**Table:** `audit.airlines_history`

This table maintains historical versions of airline records from the Silver layer. It allows the data warehouse to trace changes to airline information over time without overwriting previous versions.

| Column | Data Type | Description |
|---|---|---|
| `history_id` | BIGINT | Unique identifier for each historical record. |
| `airline_key` | TEXT | Airline business key. |
| `airline_name` | TEXT | Recorded airline name. |
| `alliance` | TEXT | Recorded airline alliance; nullable. |
| `recorded_from` | TIMESTAMPTZ | Date and time the version became active in the warehouse. |
| `recorded_to` | TIMESTAMPTZ | Date and time the version was superseded; NULL indicates the active version. |
| `change_type` | TEXT | Identifies the record as `BASELINE` or `UPDATE`. |
| `pipeline_run_id` | UUID | References the associated pipeline execution in `audit.pipeline_runs`; nullable for baseline records. |

### Historical Tracking Rules

- Original records in the Bronze layer remain unchanged.
- Previous Silver versions are retained in the audit history table.
- Each airline may have only one active history record.
- Initial Silver records are captured using the `BASELINE` change type.
- Subsequent changes are recorded using the `UPDATE` change type.
- Historical records are retained when a newer version is recorded.

### Baseline Initialization

| Metric | Result |
|---|---:|
| Initial records captured | 39 |
| Active history records | 39 |
| Baseline records | 39 |
| Existing history records before initialization | 0 |

**Status:** Baseline initialization completed successfully.
