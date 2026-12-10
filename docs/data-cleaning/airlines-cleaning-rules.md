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

## Incremental Comparison and Change Detection

### Comparison Rules

Incoming records from `bronze.airlines` are compared against `silver.airlines_clean` using `airline_key`.

Before comparison, the pipeline applies the established cleaning rules:
- Trim whitespace from airline names and alliances.
- Standardize `Skyteam` to `SkyTeam`.
- Preserve NULL alliance values.

### Record Classification

| Classification | Rule | Planned Action |
|---|---|---|
| NEW | Airline key does not exist in Silver. | Insert into Silver and record history. |
| CHANGED | Airline name or alliance differs from Silver. | Preserve previous version, then update Silver and record new history. |
| UNCHANGED | Airline name and alliance match Silver. | No update required. |

NULL-safe comparison is performed using PostgreSQL's `IS DISTINCT FROM` operator.

### Initial Comparison Test

**Source:** `bronze.airlines`  
**Target:** `silver.airlines_clean`

| Classification | Records |
|---|---:|
| NEW | 0 |
| CHANGED | 0 |
| UNCHANGED | 39 |
| Total compared | 39 |

**Result:** All 39 incoming records matched their existing cleaned Silver records. No changes were necessary.

**Status:** Comparison logic tested successfully. Automated incremental loading is not yet implemented.

## Data Loading and Change Management Policy

### UPSERT Strategy

The Airlines pipeline will use an UPSERT strategy when loading records from `bronze.airlines` into `silver.airlines_clean`.

- New airline records will be inserted.
- Existing records with the same `airline_key` will be checked for changes.
- Updated source information will be reflected in the Silver layer, subject to the approved-change policy.

### Approved Manual Changes

Administrator-approved changes must be preserved and must not be silently overwritten by subsequent automated pipeline executions.

To achieve this, approved manual changes will be maintained separately from the original Bronze source records.

The pipeline will:

1. Read the original airline records from Bronze.
2. Apply the documented cleaning and standardization rules.
3. Identify new and changed records.
4. Apply approved manual overrides where applicable.
5. Load the resulting records into Silver.
6. Record pipeline execution details in the audit logs.

### Source of Truth

- Bronze retains the original source data.
- Silver contains cleaned and standardized data.
- Approved manual overrides are maintained separately and applied during the Silver transformation process.
- Audit records provide traceability for pipeline executions and administrative changes.

### Important Design Rule

Automated pipeline executions must not silently reverse administrator-approved changes. Any override must remain traceable, including the approved value, administrator, approval date, and affected airline key.

### Implementation Status

This policy is an agreed design decision. The separate override mechanism and its integration into the automated UPSERT procedure are still pending implementation and testing.

## 7. Data Loading and Change Management Policy

### 7.1 UPSERT Strategy

The Airlines pipeline will use an UPSERT strategy to synchronize records from `bronze.airlines` into `silver.airlines_clean`.

The pipeline must handle the following scenarios:

- **New record:** Insert the airline into Silver.
- **Existing record with changes:** Update the Silver record using the latest cleaned source values.
- **Unchanged record:** Retain the existing Silver record without unnecessary updates.

The `airline_key` will serve as the matching key.

### 7.2 Approved Manual Changes

Administrator-approved changes must be preserved during subsequent automated pipeline executions.

To prevent approved changes from being overwritten, the system will maintain a separate approved-override mechanism.

The override records should include:

- Airline key
- Approved airline name
- Approved alliance
- Administrator who approved the change
- Approval timestamp
- Related change request

### 7.3 Data Authority

The system will follow these responsibilities:

| Component | Responsibility |
|---|---|
| Bronze | Preserve original source records |
| Silver | Store cleaned and standardized records |
| Approved overrides | Preserve authorized manual changes |
| Audit | Maintain execution and change history |

During processing, the pipeline will apply approved overrides after the Bronze data has been cleaned and validated.

### 7.4 Implementation Status

**Design decision:** Approved manual changes must not be silently overwritten by automated pipeline executions.

**Pending implementation:**
- Create the approved-override table.
- Integrate overrides into the Airlines pipeline.
- Implement UPSERT logic.
- Test new, changed, unchanged, and overridden records.
