# Flights Data Cleaning and Quarantine Documentation

## 1. Overview

This document describes the cleaning, validation, loading, and quarantine process implemented for the Flights dataset in the Airline Data Warehouse project.

The process follows the Medallion Architecture:

- **Bronze:** Preserves the original source records.
- **Silver:** Stores cleaned and validated flight records.
- **Quarantine:** Stores records that fail validation and cannot safely proceed to Silver.

## 2. Source and Target Tables

| Layer | Table | Purpose |
|---|---|---|
| Bronze | `bronze.flights` | Original flight records |
| Silver | `silver.flights_clean` | Cleaned and validated flight records |
| Silver | `silver.airports_clean` | Airport reference data |
| Quarantine | `quarantine.flights` | Invalid flight records |

### Source Columns

The original `bronze.flights` table contains:

- `FlightKey`
- `OriginAirportKey`
- `DestinationAirportKey`
- `AircraftType`

## 3. Airport Reference Data Preparation

During Flights validation, eight airport codes were not found in the original airport reference data:

`ANC`, `DOH`, `JK`, `KIX`, `KOA`, `LIH`, `OGG`, and `PHL`.

Seven valid airport records were added to `bronze.airports_supplemental`:

`ANC`, `DOH`, `KIX`, `KOA`, `LIH`, `OGG`, and `PHL`.

The Airports cleaning function was updated to combine the original and supplemental records.

### Airport Validation Results

| Validation | Result |
|---|---:|
| Original unique airport records | 214 |
| Supplemental airport records | 7 |
| Total Silver airport records | 221 |
| Unique airport keys | 221 |
| Invalid airport keys | 0 |
| Invalid airport names | 0 |

## 4. Flights Cleaning Rules

The cleaning function `silver.get_clean_flights()` applies the following rules:

1. Remove leading and trailing spaces using `TRIM()`.
2. Convert origin and destination airport codes to uppercase using `UPPER()`.
3. Exclude records with missing or blank flight keys.
4. Exclude records with missing or blank origin airport codes.
5. Exclude records with missing or blank destination airport codes.
6. Exclude records with missing or blank aircraft types.
7. Validate that the origin airport exists in `silver.airports_clean`.
8. Validate that the destination airport exists in `silver.airports_clean`.

A flight is returned by the cleaning function only when both airport references are valid.

## 5. Flights Loading Procedure

The procedure `silver.load_flights()` loads the results of `silver.get_clean_flights()` into `silver.flights_clean`.

It uses PostgreSQL UPSERT with `ON CONFLICT`:

- New flight keys are inserted.
- Existing flight keys with changed values are updated.
- Unchanged records are skipped.

The procedure is executed using:

```sql
CALL silver.load_flights();
```

**Important:** The UPSERT procedure does not automatically delete existing Silver records that become invalid. Those records must be handled separately.

## 6. Quarantine Implementation

A separate `quarantine` schema was created to store records that fail validation.

### Quarantine Table

Table: `quarantine.flights`

| Column | Description |
|---|---|
| `quarantine_id` | Unique quarantine record identifier |
| `flight_key` | Original flight identifier |
| `origin_airport_key` | Origin airport code |
| `destination_airport_key` | Destination airport code |
| `aircraft_type` | Aircraft type |
| `rejection_reason` | Reason the record failed validation |
| `quarantined_at` | Date and time the record was quarantined |

### Implemented Functions and Procedures

| Database Object | Purpose |
|---|---|
| `quarantine.get_invalid_flights()` | Identifies flights with missing airport references |
| `quarantine.load_invalid_flights()` | Inserts invalid flights into the quarantine table |
| `silver.get_clean_flights()` | Returns flights with valid required fields and airport references |
| `silver.load_flights()` | Loads valid flight records into Silver |

### Quarantine Process

1. Check the origin and destination airport references.
2. Identify records without matching airport keys.
3. Assign a rejection reason.
4. Insert invalid records into `quarantine.flights`.
5. Exclude invalid records from the Silver cleaning function.
6. Remove previously loaded invalid records from Silver after confirming they are safely quarantined.

The quarantine loading procedure uses `NOT EXISTS` to prevent inserting the same flight key repeatedly.

## 7. Example: AF023

During validation, the following record was identified:

| Field | Value |
|---|---|
| Flight Key | AF023 |
| Origin Airport Key | JK |
| Destination Airport Key | CDG |
| Aircraft Type | Airbus A380 |
| Rejection Reason | Origin airport not found |

The code `JK` was not found in `silver.airports_clean`.

The original Bronze record was inspected and confirmed to contain the same value. Therefore, the issue originated from the source dataset rather than the cleaning function.

No replacement airport code was invented.

### Final AF023 Status

| Layer | Record Count |
|---|---:|
| Bronze | 1 |
| Silver | 0 |
| Quarantine | 1 |

The original source record remains preserved, while the invalid record is excluded from the clean Silver table.

## 8. Final Data Validation Results

The following results were obtained after implementation:

| Validation | Result |
|---|---:|
| Bronze flight records | 390 |
| Silver flight records | 389 |
| Quarantined flight records | 1 |
| Invalid flight airport references in Silver | 0 |

The 390 original flight records are accounted for: 389 valid records in Silver and 1 invalid record in Quarantine.

## 9. Current Implementation Limitations

The current implementation covers the basic cleaning, loading, and quarantine workflow.

The following improvements are deferred:

- Automatic scheduling of cleaning and loading procedures.
- Automatic removal of previously loaded records that become invalid.
- Updating existing quarantine records when their rejection reason changes.
- Recording detailed pipeline execution statistics.
- Reprocessing quarantined records after their source data is corrected.
- Additional validation rules beyond the current required-field and airport-reference checks.

These improvements can be considered after the cleaning and loading functions for all source tables have been completed.

## 10. Implementation Status

**Status: Completed for the current Flights dataset.**

The Flights Silver table contains only records with valid airport references. The unresolved AF023 record is preserved in Bronze and Quarantine for future investigation and correction.
