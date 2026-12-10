# Airports – Data Cleaning Rules

## 1. Source Table

- **Bronze Table:** `bronze.airports`
- **Silver Table:** `silver.airports_clean`
- **Total Records:** 216
- **Columns:** `AirportKey`, `AirportName`, `City`, `Country`

## 2. Data Quality Findings

| Issue | Findings |
|---|---|
| Duplicate airport keys | 2 duplicate keys: KEF and MDW |
| Missing airport keys | 0 |
| Missing airport names | 0 |
| Missing cities | 3 |
| Missing countries | 2 |
| Country name inconsistencies | US, USA, U.S.A., and United States |

## 3. Data Cleaning Rules

| Column | Cleaning Rule |
|---|---|
| AirportKey | Remove leading and trailing spaces using `TRIM()`. |
| AirportName | Remove leading and trailing spaces using `TRIM()`. |
| City | Remove extra spaces. Preserve missing values as NULL. |
| Country | Remove extra spaces and standardize US, USA, U.S.A., and United States to `United States`. |
| Duplicate Records | Keep only one record per airport key. |
| Missing AirportKey | Exclude records with missing or blank keys. |
| Missing AirportName | Exclude records with missing or blank names. |

## 4. Duplicate Record Handling

- **KEF:** Two identical records were found. Keep one record.
- **MDW:** Two records were found with different airport names. Use `Chicago Midway International Airport` as the preferred name, subject to source verification.

## 5. Implementation

The cleaning logic is implemented through:

- `silver.get_clean_airports()` – Cleans and returns valid airport records from Bronze.
- `silver.load_airports()` – Loads cleaned records into the Silver table using UPSERT.

## 6. Important Notes

- The Bronze source table remains unchanged.
- Missing city and country values are preserved as NULL.
- Duplicate airport keys are handled to maintain one record per airport key.
- Cleaning and loading are performed through the Silver function and procedure.
