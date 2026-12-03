# 🌦️ South African Weather Pipeline

> ✅ **Status: Deliverables 0 to 4 are done.** Built step by step. This file lists only what has been run and checked. The pipeline runs with one command. A scheduled daily run is not set up yet.

[![tests](https://github.com/Mpumlwana/sa_weather_pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/Mpumlwana/sa_weather_pipeline/actions/workflows/ci.yml)

My second data engineering project: a daily pipeline that gets real weather data for 9 South African cities from the Open-Meteo API and keeps it in bronze, silver and gold Delta tables, with data quality checks and automated tests. It never duplicates rows when it runs twice.

📖 More detail: [design decisions and full results](docs/design_decisions.md) · one reflection per deliverable in [`docs/`](docs)

---

## 🏗️ Architecture

```mermaid
flowchart LR
    A[Open-Meteo archive API<br/>history by month] --> B
    C[Open-Meteo forecast API<br/>last 21 days] --> B
    B[(Bronze<br/>raw JSON, never edited)] --> S[(Silver<br/>one clean row per city per day)]
    S --> G[(Gold<br/>dim_city, dim_date,<br/>fact_weather_daily, weather_monthly)]
    S --> Q{{Quality checks<br/>PASS / WARN / FAIL}}
    G --> Q
    G -.-> P[Project 3: Databricks and Power BI]
```

Bronze keeps the raw answers. Silver keeps one clean row per city per day. Gold is the star schema for Project 3. The checks read silver and gold, and a FAIL makes the run stop with an error.

---

## 🗂️ Project Structure

```
sa_weather_pipeline/
├── Dockerfile            # Linux image: Python 3.12, Java, PySpark, Delta, pytest
├── .dockerignore         # Files Docker leaves out of the build
├── .gitignore            # Keeps secrets and data out of GitHub
├── README.md             # You are here
├── run_pipeline.ps1      # Runs the 5 stages in order, stops on failure
├── .github/workflows/
│   └── ci.yml            # Runs the tests on every push
├── data/                 # Delta tables (not uploaded to GitHub)
│   ├── bronze/           # weather_raw: raw API responses, never edited
│   ├── silver/           # weather_daily: one clean row per city per day
│   └── gold/             # dim_city, dim_date, fact_weather_daily, weather_monthly
├── src/
│   ├── cities.csv        # The 9 cities, one per province
│   ├── common.py         # Shared settings and the Spark session
│   ├── ingest_bronze.py  # History: one month per city, from January 2025
│   ├── ingest_recent.py  # Recent days: last 21 days plus today
│   ├── build_silver.py   # Bronze to silver: only new rows, MERGE
│   ├── build_gold.py     # Silver to gold: star schema for Project 3
│   └── checks.py         # 13 data quality checks: PASS, WARN or FAIL
├── tests/
│   ├── conftest.py       # Starts one Spark session for all tests
│   ├── test_pipeline.py  # 9 tests on saved samples, no API calls
│   └── sample/           # 3 real API responses, saved unchanged
└── docs/                 # Reflections and design decisions
```

---

## ✅ Deliverables Overview

| # | Deliverable | Status |
|---|---|---|
| 0 | 🧪 Feasibility test: API, Spark + Delta in Docker, design decisions | ✅ Done |
| 1 | 📥 Ingest into bronze, unchanged (Python): history plus recent days | ✅ Done |
| 2 | 🧹 Clean into silver (PySpark, Delta): one row per city per day | ✅ Done |
| 3 | 🏅 Gold star schema and monthly summary (PySpark, Delta) | ✅ Done |
| 4 | 🛡️ Data quality checks, tests on every push, one-command run, architecture diagram | ✅ Done |

---

## 🔬 Results

### 🧪 Deliverable 0: Feasibility test

- ✅ The API works. Spark 4.2.0 with Delta 4.4.1 fails on Windows (needs winutils.exe) but works in a Linux Docker container
- 📝 [Reflection](docs/reflection_deliverable_0.md)

### 📥 Deliverable 1: Ingest into bronze

- ✅ 198 history rows (22 months for 9 cities) plus 9 recent rows per run. A second run adds 0. Raw JSON is stored unchanged
- 📝 [Reflection](docs/reflection_deliverable_1.md)

### 🧹 Deliverable 2: Clean into silver

- ✅ One row per city per day, with 0 duplicates. A second run reads 0 rows and changes nothing. When a day is in both sources, the newest row wins
- 📝 [Reflection](docs/reflection_deliverable_2.md)

### 🏅 Deliverable 3: Gold tables

- ✅ Four gold tables with 0 orphan rows. Cape Town rain for October 2026 is 43.7 mm in gold and in silver
- 📝 [Reflection](docs/reflection_deliverable_3.md)

### 🛡️ Deliverable 4: Checks, tests and CI

- ✅ 13 data checks, and all 13 PASS on the current data. 5 tests feed the checks bad data to prove each one can fail
- ✅ 9 pytest tests on 3 saved real samples run in Docker, and GitHub Actions runs them on every push
- ✅ Starting from an empty `data/`, `run_pipeline.ps1` built everything: 216 bronze rows, 6309 silver rows (701 days for 9 cities), gold tables of 9, 730, 6309 and 216 rows, and 13 PASS
- 📝 [Reflection](docs/reflection_deliverable_4.md) · [Full results and decisions](docs/design_decisions.md)

---

## 🛠️ Tools & Technologies

![Python](https://img.shields.io/badge/Python-3.12-blue?logo=python)
![PySpark](https://img.shields.io/badge/PySpark-4.2.0-orange?logo=apachespark)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-4.4.1-00ADD4)
![Docker](https://img.shields.io/badge/Docker-Linux_container-2496ED?logo=docker&logoColor=white)
![pytest](https://img.shields.io/badge/pytest-9.2.0-0A9EDC?logo=pytest&logoColor=white)
![GitHub Actions](https://img.shields.io/badge/GitHub_Actions-CI-2088FF?logo=githubactions&logoColor=white)

---

## 🚀 How to Run

1. Install Docker Desktop and wait for Engine running.
2. Build the image (first build downloads about 450 MB):
   ```powershell
   docker build -t sa-weather-pipeline .
   ```
3. Run the whole pipeline (bronze, silver, gold, checks). Data goes to `data\`, which Git ignores:
   ```powershell
   powershell -ExecutionPolicy Bypass -File .\run_pipeline.ps1
   ```
4. Run the tests:
   ```powershell
   docker run --rm -v C:\projects\sa_weather_pipeline:/app -v sa-ivy-cache:/root/.ivy2.5.2 sa-weather-pipeline python -m pytest -q tests
   ```

To run one stage alone, use the same `docker run` with `python src/<name>.py`. Running the pipeline twice on the same day adds nothing.

---

## 📊 Data Source

**Source:** [Open-Meteo](https://open-meteo.com/). The free API is for non-commercial use, with fewer than 10,000 calls per day, under the CC BY 4.0 licence. Weather data by [Open-Meteo.com](https://open-meteo.com/).

---

## 📬 Connect With Me

**Lakhikhaya Mpumlwana**
[![GitHub](https://img.shields.io/badge/GitHub-Mpumlwana-black?logo=github)](https://github.com/Mpumlwana)

---

⭐ *This repository is actively updated as deliverables are completed.*
