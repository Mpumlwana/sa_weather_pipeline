# 📝 Reflection - Deliverable 2: Clean into Silver (PySpark, Delta)

## 🎯 What I Did

- Looked inside bronze first: 9 columns, 198 archive rows and 18 forecast rows, and a JSON with a `daily` part holding a list of dates and four lists of values
- Agreed the rules before writing code: one row per city per day, and the row with the newest `ingested_at` wins
- Wrote `src/build_silver.py` (120 lines) that turns each JSON into one row per day, adds the province and three flags, and MERGEs into the Delta table `weather_daily`
- First run read 216 bronze rows and built 6174 days (686 days x 9 cities). Silver had 6174 rows and 0 flagged rows
- Second run read 0 bronze rows and silver stayed at 6174
- Loaded 9 new bronze rows (225 in total). Silver read only those 9, built 198 days, and grew to 6237 rows (63 new days)
- Checked silver: 13 columns with the right types, 0 duplicate city-days, 5976 archive rows and 261 forecast rows, dates from 2025-01-01 to 2026-11-24
- Confirmed the rule: Cape Town on 28, 29 and 30 October came from the forecast, the newer source

## 💡 What I Learned

- ✅ A list inside JSON becomes one row per day with `arrays_zip` and `explode`
- ✅ A MERGE inserts new days and updates an existing day only when the incoming row is newer
- ✅ A watermark (the newest bronze `ingested_at` silver has used) lets silver read only new bronze rows
- ✅ Working out the expected count first (686 days x 9 = 6174) shows quickly if a result is right
- ✅ A throw-away script that only reads is a safe way to look inside a table

## 🧗 Challenges I Faced

- `Add-Content` ran twice, so the script was 7452 bytes and 193 lines instead of 4599 and 120. I replaced the file with `Set-Content` and added part 2 once
- The script had only been syntax-checked before its first real run, so I did not know if it would work. It worked the first time
- One weak spot is not tested yet: a bronze row with an `ingested_at` older than the watermark would be missed
- I have not yet checked whether the updated days really changed in value

## 🛠️ Tools Used

`Python` · `PySpark` · `Delta Lake` · `Docker` · `PowerShell` · `Git` · `GitHub`

---

*Deliverable 2 of the South African Weather Pipeline project*
