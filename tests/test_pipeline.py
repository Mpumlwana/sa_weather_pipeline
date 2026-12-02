"""Tests on a small saved sample. They never call the real API."""

import json
from datetime import date, datetime
from pathlib import Path

import build_silver
import checks

SAMPLE = Path(__file__).resolve().parent / "sample"
DAY_COLUMNS = ["city", "source", "ingested_at", "day", "temp_max_c", "temp_min_c", "rain_mm", "wind_max_kmh"]


def read_sample(name):
    return (SAMPLE / name).read_text(encoding="utf-8")


def bronze_rows(spark, rows):
    return spark.createDataFrame(rows, ["city", "source", "ingested_at", "response_body"])


def test_explode_gives_one_row_per_day(spark):
    text = read_sample("archive_cape_town_2025-01.json")
    daily = json.loads(text)["daily"]
    bronze = bronze_rows(spark, [("Cape Town", "archive", datetime(2025, 2, 1), text)])
    days = build_silver.explode_days(bronze).orderBy("day").collect()
    assert len(days) == len(daily["time"]) == 31
    assert days[0]["day"] == "2025-01-01"
    assert days[0]["temp_max_c"] == daily["temperature_2m_max"][0]
    assert days[-1]["rain_mm"] == daily["precipitation_sum"][-1]


def test_keep_latest_picks_the_newest_row(spark):
    old = read_sample("archive_cape_town_2025-01.json")
    data = json.loads(old)
    data["daily"]["temperature_2m_max"][0] = 99.0
    newer = json.dumps(data)
    bronze = bronze_rows(spark, [
        ("Cape Town", "archive", datetime(2025, 2, 1), old),
        ("Cape Town", "forecast", datetime(2025, 2, 2), newer),
    ])
    best = build_silver.keep_latest(build_silver.explode_days(bronze)).collect()
    assert len(best) == 31
    assert {r["source"] for r in best} == {"forecast"}
    first = [r for r in best if r["day"] == "2025-01-01"][0]
    assert first["temp_max_c"] == 99.0


def test_flags_mark_bad_rows(spark):
    t = datetime(2025, 2, 1)
    rows = [
        ("Cape Town", "archive", t, "2025-01-01", 20.0, 10.0, 0.0, 15.0),
        ("Cape Town", "archive", t, "2025-01-02", 10.0, 20.0, 0.0, 15.0),
        ("Cape Town", "archive", t, "2025-01-03", 20.0, 10.0, -1.0, 15.0),
        ("Cape Town", "archive", t, "2025-01-04", None, 10.0, 0.0, 15.0),
    ]
    out = build_silver.add_columns(spark, spark.createDataFrame(rows, DAY_COLUMNS)).collect()
    by_day = {r["date"].isoformat(): r for r in out}
    good = by_day["2025-01-01"]
    assert not (good["flag_missing"] or good["flag_min_above_max"] or good["flag_negative"])
    assert good["province"] == "Western Cape"
    assert by_day["2025-01-02"]["flag_min_above_max"]
    assert by_day["2025-01-03"]["flag_negative"]
    assert by_day["2025-01-04"]["flag_missing"]


def days(spark, rows):
    return spark.createDataFrame(rows, ["city", "date"])


def test_duplicate_days_check_can_fail(spark):
    clean = days(spark, [("Cape Town", date(2025, 1, 1)), ("Cape Town", date(2025, 1, 2))])
    dirty = days(spark, [("Cape Town", date(2025, 1, 1)), ("Cape Town", date(2025, 1, 1))])
    assert checks.duplicate_days(clean) == 0
    assert checks.duplicate_days(dirty) == 1


def test_gap_days_check_can_fail(spark):
    whole = days(spark, [("Cape Town", date(2025, 1, 1)), ("Cape Town", date(2025, 1, 2))])
    gap = days(spark, [("Cape Town", date(2025, 1, 1)), ("Cape Town", date(2025, 1, 3))])
    assert checks.gap_days(whole) == 0
    assert checks.gap_days(gap) == 1


def test_uneven_cities_check_can_fail(spark):
    even = days(spark, [("Cape Town", date(2025, 1, 1)), ("Durban", date(2025, 1, 1))])
    uneven = days(spark, [("Cape Town", date(2025, 1, 1)), ("Cape Town", date(2025, 1, 2)), ("Durban", date(2025, 1, 1))])
    assert checks.uneven_cities(even) == 0
    assert checks.uneven_cities(uneven) == 1


def test_days_late_check_can_warn(spark):
    today = date(2026, 12, 1)
    fresh = days(spark, [("Cape Town", date(2026, 12, 1))])
    stale = days(spark, [("Cape Town", date(2026, 11, 24))])
    assert checks.days_late(fresh, today) == 0
    assert checks.days_late(stale, today) == 4


def test_orphan_facts_check_can_fail(spark):
    fact = spark.createDataFrame([(20250101, 1), (20250101, 99)], ["date_key", "city_key"])
    city = spark.createDataFrame([(1, "Cape Town")], ["city_key", "city"])
    dates = spark.createDataFrame([(20250101,)], ["date_key"])
    assert checks.orphan_facts(fact, city, dates) == 1


def test_status_levels():
    assert checks.status("FAIL", 0) == "PASS"
    assert checks.status("FAIL", 3) == "FAIL"
    assert checks.status("WARN", 2) == "WARN"
