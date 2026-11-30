"""Build the gold tables (a star schema for Project 3) from silver."""

from datetime import date

from pyspark.sql import Window
from pyspark.sql import functions as F

import common

SILVER_TABLE = str(common.SILVER_DIR / "weather_daily")
RAIN_DAY_MM = 1.0


def build_dim_city(spark):
    cities = spark.read.csv(str(common.CITIES_FILE), header=True)
    order = Window.orderBy("city")
    return cities.select(
        F.row_number().over(order).alias("city_key"),
        "city",
        "province",
        F.col("latitude").cast("double").alias("latitude"),
        F.col("longitude").cast("double").alias("longitude"),
    )


def build_dim_date(spark, silver):
    row = silver.agg(F.min("date").alias("lo"), F.max("date").alias("hi")).first()
    start = date(row["lo"].year, 1, 1)
    end = date(row["hi"].year, 12, 31)
    days = spark.range((end - start).days + 1)
    d = days.select(F.date_add(F.lit(start), F.col("id").cast("int")).alias("date"))
    month = F.month("date")
    iso_day = ((F.dayofweek("date") + 5) % 7) + 1
    season = (
        F.when(month.isin(12, 1, 2), "Summer")
        .when(month.isin(3, 4, 5), "Autumn")
        .when(month.isin(6, 7, 8), "Winter")
        .otherwise("Spring")
    )
    return d.select(
        F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
        "date",
        F.year("date").alias("year"),
        F.quarter("date").alias("quarter"),
        month.alias("month"),
        F.date_format("date", "MMMM").alias("month_name"),
        F.dayofmonth("date").alias("day"),
        iso_day.alias("day_of_week"),
        F.date_format("date", "EEEE").alias("day_name"),
        (iso_day >= 6).alias("is_weekend"),
        season.alias("season"),
    )


def build_fact(silver, dim_city):
    keys = dim_city.select("city_key", "city")
    df = silver.join(keys, "city", "inner")
    any_flag = F.col("flag_missing") | F.col("flag_min_above_max") | F.col("flag_negative")
    return df.select(
        F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
        "city_key",
        "date",
        "temp_max_c",
        "temp_min_c",
        F.round(F.col("temp_max_c") - F.col("temp_min_c"), 1).alias("temp_range_c"),
        "rain_mm",
        "wind_max_kmh",
        (F.col("rain_mm") >= RAIN_DAY_MM).alias("is_rain_day"),
        "source",
        (F.col("source") == "forecast").alias("is_forecast"),
        any_flag.alias("has_flag"),
    )


def build_monthly(fact):
    month_start = F.trunc("date", "month").alias("month_start")
    g = fact.groupBy("city_key", month_start)
    out = g.agg(
        F.round(F.avg("temp_max_c"), 1).alias("avg_temp_max_c"),
        F.round(F.avg("temp_min_c"), 1).alias("avg_temp_min_c"),
        F.max("temp_max_c").alias("hottest_day_c"),
        F.min("temp_min_c").alias("coldest_night_c"),
        F.round(F.sum("rain_mm"), 1).alias("total_rain_mm"),
        F.sum(F.col("is_rain_day").cast("int")).alias("rain_days"),
        F.max("wind_max_kmh").alias("max_wind_kmh"),
        F.count("*").alias("days_loaded"),
        F.sum(F.col("is_forecast").cast("int")).alias("forecast_days"),
    )
    in_month = F.dayofmonth(F.last_day("month_start"))
    return out.select(
        "city_key",
        "month_start",
        F.year("month_start").alias("year"),
        F.month("month_start").alias("month"),
        "avg_temp_max_c", "avg_temp_min_c", "hottest_day_c", "coldest_night_c",
        "total_rain_mm", "rain_days", "max_wind_kmh", "days_loaded",
        in_month.alias("days_in_month"),
        (F.col("days_loaded") == in_month).alias("is_complete_month"),
        "forecast_days",
    )


def write_table(spark, df, name):
    path = str(common.GOLD_DIR / name)
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path)
    return spark.read.format("delta").load(path).count()


def main():
    spark = common.get_spark("build_gold")
    silver = spark.read.format("delta").load(SILVER_TABLE)
    dim_city = build_dim_city(spark)
    dim_date = build_dim_date(spark, silver)
    fact = build_fact(silver, dim_city)
    monthly = build_monthly(fact)
    tables = [("dim_city", dim_city), ("dim_date", dim_date),
              ("fact_weather_daily", fact), ("weather_monthly", monthly)]
    for name, df in tables:
        print(name, "rows:", write_table(spark, df, name))
    spark.stop()


if __name__ == "__main__":
    main()
