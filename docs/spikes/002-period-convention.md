# 002: EIA `period` convention (OQ-8)

## Question

Does the EIA API v2 `period` on `electricity/rto` routes mark the start or the end of the hour?

## Quotes

All three sources were read on 2026-12-04.

| Source | Section | Quote | Describes | Status |
|---|---|---|---|---|
| <https://www.eia.gov/electricity/930-content/about.html> | "Time reporting" | "Hourly data are published using the hour ending time reporting convention." | Published data. The section does not mention the API. | documentation |
| <https://www.eia.gov/opendata/documentation.php> | "Date Range" | "the period parameters have changed, indicating that we are now viewing monthly data" | The API response, for a monthly `retail-sales` example. The page does not say what an hourly `period` marks. | documentation |
| <https://www.eia.gov/opendata/eia-api-swagger.zip> (`eia-api-swagger.yaml`) | `paths`, `/v2/electricity/rto/region-data/data` | "API data with query params" | The API. The file has no `period` field or description, only `startPeriod` and `endPeriod`, both without a description. | documentation |

## Answer

**END** (the end of the hour), established by the test below, not by documentation: the only
hour-ending statement is about published data, and neither API source says what an hourly `period`
marks.

## What would settle it

Run on 2026-12-04; see the test section. Compare the API with a file that EIA publishes:

1. Request `region-data` with `frequency=hourly` and `type=D` for one balancing authority and one
   past day.
2. Download the six-month balance CSV covering that day (the "About the EIA-930 data" page, "Data
   availability", says how) and convert its hour-ending timestamps to UTC.
3. Line up the two demand series. If they match at the same timestamp, `period` is the end of the
   hour. If each API value matches the CSV value stamped one hour later, it is the start.

Use a full day, not one hour, so that a revised or repeated value cannot decide the result.

The test used 8 hours, not a full day; values change every hour, so 8 to 0 is conclusive for
region-data, CISO, D on that date. Other routes are re-checked by fixtures in implementation.

**API key:** needed for step 1 (one request), not for the CSV. No EIA response is saved in the
repository to use instead.

## Test (2025-01-01, CISO demand, 09 to 16 UTC)

Run on 2026-12-04. The CSV is the EIA-930 six-month balance file, and the request used one API call.

| Reading of the API `period` | API value at T compared with the file value at | Matches |
|---|---|---|
| End of the hour | T | 8 |
| Start of the hour | T + 1 hour | 0 |

- Periods compared: 8. API periods with no file value to compare: 0.
- Values were compared as strings.
- Conclusion: **END**.
- Limits: one balancing authority, one series (`D`) and 8 hours, from the `region-data` route only.
