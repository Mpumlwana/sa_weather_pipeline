"""Build the silver table: one clean row per city per day, from bronze."""

from delta import DeltaTable
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

import common

BRONZE_TABLE = str(common.BRONZE_DIR / "weather_raw")
SILVER_TABLE = str(common.SILVER_DIR / "weather_daily")

DOUBLES = T.ArrayType(T.DoubleType())
JSON_SCHEMA = T.StructType([T.StructField("daily", T.StructType([
    T.StructField("time", T.ArrayType(T.StringType())),
    T.StructField("temperature_2m_max", DOUBLES),
    T.StructField("temperature_2m_min", DOUBLES),
    T.StructField("precipitation_sum", DOUBLES),
    T.StructField("wind_speed_10m_max", DOUBLES),
]))])


def silver_exists(spark):
    return DeltaTable.isDeltaTable(spark, SILVER_TABLE)


def read_watermark(spark):
    """Newest bronze ingested_at that silver has already used."""
    if not silver_exists(spark):
        return None
    df = spark.read.format("delta").load(SILVER_TABLE)
    return df.agg(F.max("bronze_ingested_at")).first()[0]


def explode_days(bronze):
    """One row per city per day, from the raw JSON text."""
    parsed = bronze.withColumn("j", F.from_json("response_body", JSON_SCHEMA))
    d = "j.daily."
    zipped = F.arrays_zip(
        F.col(d + "time").alias("day"),
        F.col(d + "temperature_2m_max").alias("temp_max_c"),
        F.col(d + "temperature_2m_min").alias("temp_min_c"),
        F.col(d + "precipitation_sum").alias("rain_mm"),
        F.col(d + "wind_speed_10m_max").alias("wind_max_kmh"),
    )
    rows = parsed.select("city", "source", "ingested_at", F.explode(zipped).alias("z"))
    return rows.select("city", "source", "ingested_at", "z.*")


def keep_latest(days):
    """Rule A: for each city and day, the row with the newest ingested_at wins."""
    order = Window.partitionBy("city", "day").orderBy(F.col("ingested_at").desc(), F.col("source"))
    ranked = days.withColumn("rn", F.row_number().over(order))
    return ranked.filter(F.col("rn") == 1).drop("rn")


def add_columns(spark, days):
    cities = spark.read.csv(str(common.CITIES_FILE), header=True).select("city", "province")
    df = days.join(cities, "city", "left").withColumn("date", F.to_date("day"))
    values = ["temp_max_c", "temp_min_c", "rain_mm", "wind_max_kmh"]
    missing = F.lit(False)
    for name in values:
        missing = missing | F.col(name).isNull()
    inverted = F.coalesce(F.col("temp_min_c") > F.col("temp_max_c"), F.lit(False))
    negative = F.coalesce((F.col("rain_mm") < 0) | (F.col("wind_max_kmh") < 0), F.lit(False))
    return df.select(
        "city", "province", "date", *values, "source",
        F.col("ingested_at").alias("bronze_ingested_at"),
        missing.alias("flag_missing"),
        inverted.alias("flag_min_above_max"),
        negative.alias("flag_negative"),
        F.current_timestamp().alias("silver_loaded_at"),
    )


def merge_into_silver(spark, silver):
    if not silver_exists(spark):
        silver.write.format("delta").save(SILVER_TABLE)
        return
    target = DeltaTable.forPath(spark, SILVER_TABLE)
    (target.alias("t").merge(silver.alias("s"), "t.city = s.city AND t.date = s.date")
        .whenMatchedUpdateAll(condition="s.bronze_ingested_at > t.bronze_ingested_at")
        .whenNotMatchedInsertAll()
        .execute())


def count_silver(spark):
    if not silver_exists(spark):
        return 0
    return spark.read.format("delta").load(SILVER_TABLE).count()


def main():
    spark = common.get_spark("build_silver")
    mark = read_watermark(spark)
    bronze = spark.read.format("delta").load(BRONZE_TABLE).filter(F.col("http_status") == 200)
    if mark is not None:
        bronze = bronze.filter(F.col("ingested_at") > F.lit(mark))
    n_bronze = bronze.count()
    before = count_silver(spark)
    if n_bronze > 0:
        silver = add_columns(spark, keep_latest(explode_days(bronze))).cache()
        n_days = silver.count()
        merge_into_silver(spark, silver)
    else:
        n_days = 0
    after = count_silver(spark)
    print("new bronze rows read:", n_bronze)
    print("days after cleaning:", n_days)
    print("silver rows before:", before)
    print("silver rows after:", after)
    if after > 0:
        df = spark.read.format("delta").load(SILVER_TABLE)
        flagged = df.filter("flag_missing OR flag_min_above_max OR flag_negative").count()
        print("rows with a flag:", flagged)
    spark.stop()


if __name__ == "__main__":
    main()
