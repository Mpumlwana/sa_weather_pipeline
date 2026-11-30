# 📝 Reflection - Deliverable 3: Gold Tables (PySpark, Delta)

## 🎯 What I Did

- Agreed four gold tables shaped as a star schema for Project 3: `dim_city`, `dim_date`, `fact_weather_daily` and `weather_monthly`
- Wrote `src/build_gold.py` (124 lines) that builds all four from silver and overwrites the Delta tables, so it gives the same result on every run
- First run: `fact_weather_daily` had 6237 rows and `weather_monthly` had 207. The `dim_city` and `dim_date` lines scrolled out of my output, so I checked them in the next step
- Checked gold with a throw-away script: 9 cities, 730 dates, 6237 fact rows and 207 monthly rows
- Found 0 fact rows without a city and 0 without a date, and 9 incomplete months (November 2026, one per city)
- Cross-checked one number: Cape Town rain for October 2026 was 43.7 mm in gold and 43.7 mm in silver
- Ran the build a second time and got the same four counts

## 💡 What I Learned

- ✅ A star schema is a fact table of measures with keys, plus dimension tables that describe the keys
- ✅ A `date_key` written as a number like 20261124 makes the join to `dim_date` simple
- ✅ `dim_date` covers full calendar years, so it has 730 days while silver has 693, and 37 days have no weather yet
- ✅ Marking a partial month with `is_complete_month` stops a report from treating November as a whole month
- ✅ Rebuilding gold from silver with an overwrite is safe to run twice, because the result is the same each time
- ✅ Computing one number two ways (gold and silver) is a good check that the grouping is right

## 🧗 Challenges I Faced

- I asked for only the last 8 lines of output, and Spark warnings pushed the `dim_city` and `dim_date` counts out of view, so I could not confirm them until the next step
- A warning about a window with no partition appeared many times. It comes from numbering 9 cities, so it is harmless here, but I did not test that explanation
- A rain day (1 mm or more) and the southern hemisphere seasons are my own definitions, and I did not check them against an official standard
- Nothing is connected to Power BI yet, so Project 3 will show if these shapes work well

## 🛠️ Tools Used

`Python` · `PySpark` · `Delta Lake` · `Docker` · `PowerShell` · `Git` · `GitHub`

---

*Deliverable 3 of the South African Weather Pipeline project*
