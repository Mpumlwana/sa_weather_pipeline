# 🧭 Design Decisions and Full Results

This file holds the detail behind the README. It grows with every deliverable. Last updated: Deliverable 3.

---

## 🔬 Deliverable 0: Feasibility test

| Question | Answer |
|---|---|
| Can we reach the Open-Meteo API? | ✅ Yes: the forecast and history endpoints both returned data |
| Does it give history? | ✅ Yes: a daily request for 1 to 3 January 2025 worked |
| Does Spark 4.2.0 with Delta 4.4.1 run on Windows? | ❌ No: Delta needs winutils.exe there |
| Does it run in a Linux container (Docker)? | ✅ Yes: a Delta table was written and read back |
| Does the data survive the container? | ✅ Yes: a mounted folder kept 3 Delta versions (0, 1 and 2) |
| Does a second run duplicate rows? | ✅ No: the table kept 5 rows, and the log shows one add and one remove |

---

## 📥 Deliverable 1: Ingest into bronze

| Question | Answer |
|---|---|
| Which cities? | ✅ 9, one per province, listed in `src/cities.csv` |
| How much history was loaded? | ✅ 198 rows: 22 months (January 2025 to October 2026) for 9 cities |
| Does a second history run add rows? | ✅ No: 198 skipped, 0 added |
| Is the raw JSON stored unchanged? | ✅ Yes: checked 2 degree signs and 0 garbled characters |
| How are recent days loaded? | ✅ The forecast address with past_days=21: 9 rows per run, one per city |
| Does a second recent-days run add rows? | ✅ No: same day, 9 skipped, 0 added |
| Do the two sources agree? | ✅ Mostly: for Cape Town, 4 of 5 overlapping days were equal and 1 differed by 0.1 degrees (maximum temperature and rain only) |

**What went wrong, and the fix:**

- A 14-day look-back left 1 and 2 November missing once the run was 3 days later, so it was raised to 21 days
- Hand-counted file sizes were wrong several times, so sizes are now measured by a script

---

## 🧹 Deliverable 2: Clean into silver

| Question | Answer |
|---|---|
| What does silver hold? | ✅ Table `weather_daily`: city, province, date, temp_max_c, temp_min_c, rain_mm, wind_max_kmh, source, bronze_ingested_at, three flags and silver_loaded_at |
| How many rows? | ✅ 6237: one per city per day, 9 cities, 2025-01-01 to 2026-11-24 |
| Any duplicate city-days? | ✅ No: 0 |
| Any flagged rows? | ✅ No: 0 (missing value, min above max, negative rain or wind) |
| First run? | ✅ Read 216 bronze rows, built 6174 days (686 x 9) |
| Second run? | ✅ Read 0 bronze rows, silver stayed at 6174 |
| New bronze data? | ✅ 9 new rows: silver read only those, built 198 days, added 63 new days and updated the existing ones (6237 rows) |
| Which source wins? | ✅ The newest row: 5976 rows are archive and 261 are forecast. Cape Town on 28 to 30 October is from the forecast |

**What went wrong, and the fix:**

- `Add-Content` ran twice and made the script twice as long (7452 bytes, 193 lines), so the file was replaced with `Set-Content` and part 2 was added once

**Not known yet:**

- Whether old values are ever revised, and how many past days the forecast address allows beyond 21
- Whether the updated days really changed in value
- A bronze row with an `ingested_at` older than the silver watermark would be missed (not tested)

---

## 🏅 Deliverable 3: Gold tables (star schema)

| Question | Answer |
|---|---|
| Which tables? | ✅ `dim_city` (9 rows), `dim_date` (730 days: all of 2025 and 2026), `fact_weather_daily` (6237 rows), `weather_monthly` (207 rows) |
| Do all fact rows find their city and date? | ✅ Yes: 0 without a city, 0 without a date |
| Which months are incomplete? | ✅ November 2026 for all 9 cities (9 rows), marked with `is_complete_month` |
| Do monthly totals match silver? | ✅ Cape Town rain for October 2026: 43.7 mm in gold and in silver |
| Is a second run the same? | ✅ Yes: the same four counts |

**Our definitions:** a rain day is 1 mm of rain or more. Seasons are for the southern hemisphere (summer December to February, autumn March to May, winter June to August, spring September to November). We did not check these against an official standard.

**Not known yet:** how well these tables work in Power BI (Project 3).

---

## 📐 Design decisions so far

- Spark and Delta run in a Linux container, with exact versions pinned
- Every API call sends timezone=Africa/Johannesburg, because the default is GMT
- Bronze keeps each API response unchanged, with an ingested_at time and a source (archive or forecast)
- Bronze is append only: a request window already stored with status 200 is skipped, so the pipeline is safe to run twice
- The same day can appear more than once in bronze, so silver keeps one row per city per day
- Today is worked out in South African time (UTC+2), because the container clock is UTC
- Silver uses only bronze rows with status 200
- When a day appears more than once, the row with the newest ingested_at wins, and a MERGE updates an existing day only if the new row is newer
- Silver remembers the newest bronze ingested_at it has used, and reads only newer bronze rows
- Bad rows are flagged, not deleted
- Gold is a star schema: one fact table and two dimensions, joined by a city_key and a date_key (a number like 20261124)
- Gold is rebuilt completely from silver on every run (overwrite), so a second run gives the same result
- Incomplete months are marked, and forecast days are marked, so reports do not mistake them for final data
- Tests run on a saved sample, never on the real API
- Data lives in a mounted folder outside the container, and is never uploaded to GitHub
- Weather only for now: ZAR exchange rates are untested, so they are a later extension

## 🛡️ Deliverable 4 results

| What | Result |
|---|---|
| Data checks | 13 checks: 8 at FAIL level and 5 at WARN level. Each counts bad rows, and 0 is PASS |
| Check results | First run: 12 PASS and 1 WARN (4 days late). After the pipeline refreshed the data: 13 PASS |
| Tests | 9 pytest tests on 3 saved real samples. 9 passed in 29.49 seconds in Docker |
| CI | GitHub Actions runs the tests on every push (Python 3.12, Java 21, pyspark 4.2.0, delta-spark 4.4.1, pytest 9.2.0) |
| Silver refresh | 18 new bronze rows read. Silver 6237 to 6309 rows (8 new days for 9 cities) |
| Fresh run from an empty data folder | Bronze 216, silver 6309, gold 9, 730, 6309 and 216 rows, 13 PASS |

### Decisions

- A check counts bad rows, so 0 means PASS and any other number is a problem
- WARN is for known problems in the data. FAIL is for a broken rule, and it makes the run stop with an error
- The check limits are my own choices, not official standards: maximum temperature above 55, minimum below -20, rain above 500, wind above 250, and stale after 3 days
- The 3 test samples are real Open-Meteo responses saved unchanged. They are public data under CC BY 4.0, so they are the only data files in the repository
- Tests never call the API, so they are fast and give the same answer every time

### Not known yet

- Whether the API ever changes old values after publishing them
- What happens on a day when the UTC date and the South African date are different, because `ingest_bronze.py` uses UTC and `ingest_recent.py` uses South African time
- Whether a bronze row with an older `ingested_at` than the silver watermark would be missed
- Whether the gold tables work well in Power BI (Project 3)
