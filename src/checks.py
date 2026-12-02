"""Data quality checks. Each check counts BAD rows: 0 is PASS, more is WARN or FAIL."""

import sys
from datetime import datetime, timedelta, timezone

from pyspark.sql import functions as F

import common

SA_TIME = timezone(timedelta(hours=2))
STALE_DAYS = 3
VALUES = ["temp_max_c", "temp_min_c", "rain_mm", "wind_max_kmh"]


def table(spark, folder, name):
    return spark.read.format("delta").load(str(folder / name))


def non_200_rows(bronze):
    return bronze.filter(F.col("http_status") != 200).count()


def empty_bodies(bronze):
    ok = F.col("http_status") == 200
    empty = F.col("response_body").isNull() | (F.col("response_body") == "")
    return bronze.filter(ok & empty).count()


def null_keys(silver):
    return silver.filter(F.col("city").isNull() | F.col("date").isNull()).count()


def duplicate_days(silver):
    return silver.groupBy("city", "date").count().filter(F.col("count") > 1).count()


def gap_days(silver):
    """Days missing (or extra) between each city first and last date."""
    g = silver.groupBy("city").agg(F.min("date").alias("lo"), F.max("date").alias("hi"), F.count("*").alias("n"))
    off = F.abs(F.datediff("hi", "lo") + 1 - F.col("n"))
    return g.agg(F.sum(off)).first()[0] or 0


def uneven_cities(silver):
    counts = silver.groupBy("city").count()
    top = counts.agg(F.max("count")).first()[0]
    return counts.filter(F.col("count") != top).count()


def missing_values(silver):
    cond = F.lit(False)
    for name in VALUES:
        cond = cond | F.col(name).isNull()
    return silver.filter(cond).count()


def min_above_max(silver):
    return silver.filter(F.col("temp_min_c") > F.col("temp_max_c")).count()


def implausible_values(silver):
    """The limits are my own choice for South Africa, not an official standard."""
    temp = (F.col("temp_max_c") > 55) | (F.col("temp_min_c") < -20)
    rain = (F.col("rain_mm") < 0) | (F.col("rain_mm") > 500)
    wind = (F.col("wind_max_kmh") < 0) | (F.col("wind_max_kmh") > 250)
    return silver.filter(temp | rain | wind).count()


def days_late(silver, today):
    newest = silver.agg(F.max("date")).first()[0]
    return max(0, (today - newest).days - STALE_DAYS)


def orphan_facts(fact, city, dates):
    no_city = fact.join(city, "city_key", "left_anti").count()
    no_date = fact.join(dates, "date_key", "left_anti").count()
    return no_city + no_date


def fact_vs_silver(silver, fact):
    return abs(silver.count() - fact.count())


def monthly_mismatch(fact, monthly):
    month_start = F.trunc("date", "month").alias("month_start")
    sums = fact.groupBy("city_key", month_start).agg(F.sum("rain_mm").alias("rain"))
    j = sums.join(monthly, ["city_key", "month_start"], "full_outer")
    gone = F.col("rain").isNull() | F.col("total_rain_mm").isNull()
    off = F.abs(F.col("rain") - F.col("total_rain_mm")) > 0.051
    return j.filter(gone | off).count()


def run_all(spark, today):
    bronze = table(spark, common.BRONZE_DIR, "weather_raw")
    silver = table(spark, common.SILVER_DIR, "weather_daily")
    fact = table(spark, common.GOLD_DIR, "fact_weather_daily")
    city = table(spark, common.GOLD_DIR, "dim_city")
    dates = table(spark, common.GOLD_DIR, "dim_date")
    monthly = table(spark, common.GOLD_DIR, "weather_monthly")
    return [
        ("bronze: rows with a status other than 200", "WARN", non_200_rows(bronze)),
        ("bronze: status 200 but an empty body", "FAIL", empty_bodies(bronze)),
        ("silver: city or date is null", "FAIL", null_keys(silver)),
        ("silver: duplicate city-days", "FAIL", duplicate_days(silver)),
        ("silver: missing days inside a city range", "FAIL", gap_days(silver)),
        ("silver: cities with a different row count", "FAIL", uneven_cities(silver)),
        ("silver: rows with a missing value", "WARN", missing_values(silver)),
        ("silver: min temperature above max", "WARN", min_above_max(silver)),
        ("silver: implausible values", "WARN", implausible_values(silver)),
        ("silver: days late (newest date vs today)", "WARN", days_late(silver, today)),
        ("gold: fact rows with no city or no date", "FAIL", orphan_facts(fact, city, dates)),
        ("gold: fact rows differ from silver rows", "FAIL", fact_vs_silver(silver, fact)),
        ("gold: months with a rain total that differs", "FAIL", monthly_mismatch(fact, monthly)),
    ]


def status(level, bad):
    return "PASS" if bad == 0 else level


def main():
    spark = common.get_spark("checks")
    today = datetime.now(SA_TIME).date()
    results = run_all(spark, today)
    counts = {"PASS": 0, "WARN": 0, "FAIL": 0}
    for name, level, bad in results:
        st = status(level, bad)
        counts[st] += 1
        print(st.ljust(5), str(bad).rjust(6), name)
    print("SUMMARY PASS:", counts["PASS"], "WARN:", counts["WARN"], "FAIL:", counts["FAIL"])
    spark.stop()
    sys.exit(1 if counts["FAIL"] > 0 else 0)


if __name__ == "__main__":
    main()
