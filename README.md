# Automated Air Quality ETL Pipeline

I wanted to see how air quality changes across Indian cities over the year, so I built a
pipeline that collects the data every day. It pulls hourly pollution readings (PM2.5, PM10,
NO2, SO2, O3, CO) for 10 cities: Delhi, Mumbai, Kolkata, Chennai, Bengaluru, Hyderabad,
Ahmedabad, Pune, Jaipur and Lucknow. The raw files go to S3 as they are, so I can always
reprocess them. Then pandas cleans them up and turns them into daily numbers, including
India's official AQI.

Everything lands in a Postgres star schema (one fact table plus city, date and pollutant
dimensions), which makes queries like "how much worse is Delhi in winter than during the
monsoon" easy to write. Airflow runs the pipeline each morning. Before any data reaches the
reporting tables, it goes through a set of checks: missing cities, duplicates, impossible
values, incomplete days. If a batch fails, it doesn't get published, and the bad rows are
saved separately with the reason they were rejected.

You can run the whole thing locally with Docker (Postgres, MinIO standing in for S3, and
Airflow).

**Stack:** Python · Apache Airflow · AWS S3 (or MinIO locally) · pandas · PostgreSQL

## How it works

```
 Open-Meteo Air Quality API (JSON, no key)
        │  extract_to_s3          one file per city per day, untouched
        ▼
 s3://<bucket>/raw/air_quality/dt=YYYY-MM-DD/<city>.json
        │  transform_and_validate  pandas: clean → hourly → daily aggregates + CPCB AQI
        │                          row-level DQ: bad rows quarantined
        ▼
 s3://<bucket>/processed/air_quality/dt=YYYY-MM-DD/{clean,rejected}.parquet
        │  load_staging           aq.stg_air_quality_daily  +  aq.dq_rejected_records
        ▼
    dq_gate  ── FAIL ──► task fails, publish never runs, reporting tables untouched
        │ PASS
        ▼
    publish                aq.fact_air_quality_daily (upsert)  →  aq.vw_city_daily_aqi
```

## Project layout

```
dags/air_quality_etl_dag.py     Airflow DAG (TaskFlow API), daily 07:00 IST
src/aq_pipeline/
  config.py                     cities, pollutants, thresholds, env vars
  extract.py                    API client with retries → raw JSON in S3
  transform.py                  pandas cleaning + daily aggregation
  aqi.py                        India National AQI (CPCB) sub-index calculation
  quality.py                    row-level rules + SQL batch gate
  load.py                       schema, staging, quarantine, publish
  pipeline.py                   task functions shared by Airflow and the CLI
sql/schema.sql                  star schema, staging, DQ tables, AQI view
sql/analysis.sql                city-wise and seasonal trend queries
scripts/run_pipeline.py         run or backfill without Airflow
tests/                          unit tests + PostgreSQL/S3 integration tests
```

## Data model (star schema)

| Table | Grain / purpose |
|---|---|
| `aq.fact_air_quality_daily` | one row per **city × day × pollutant**: avg / min / max, max 8-h avg, hours observed, AQI sub-index, S3 lineage key |
| `aq.dim_city` | city, state, region, lat/long (upserted from `config.py`) |
| `aq.dim_date` | 2020–2030 calendar with IMD season (Winter, Summer, Monsoon, Post-Monsoon), weekday/weekend |
| `aq.dim_pollutant` | PM2.5, PM10, NO2, SO2, O3, CO with unit and AQI averaging basis |
| `aq.vw_city_daily_aqi` | overall daily AQI per city (max sub-index, CPCB rule: ≥3 pollutants incl. PM), category, dominant pollutant |
| `aq.stg_air_quality_daily` | per-batch staging area the DQ gate inspects |
| `aq.dq_rejected_records`, `aq.dq_run_log` | quarantined rows with reasons; every check result per batch |

## Data-quality checks

**Row level (pandas, before load).** Rows that fail go to `dq_rejected_records` with a reason:
null keys, unknown pollutant, fewer than 18 of 24 hourly readings, negative values, values
above physical limits, min > avg > max inconsistencies, duplicates. During cleaning, negative
or impossible hourly readings, readings from other days and duplicate hours are dropped.

**Batch gate (SQL on staging).** If any check fails, the batch is not published: batch not
empty, ≥80 % of cities present, every city has PM2.5 or PM10, unique grain, no null keys,
valid value ranges, all cities and pollutants exist in the dimensions, and no rows from other
dates. Results are written to `dq_run_log`.

## Run it locally (Docker)

```bash
docker compose up --build
# Airflow UI: http://localhost:8080  (user "admin"; the password is printed in the airflow
#   container logs and saved to standalone_admin_password.txt inside it)
# MinIO console: http://localhost:9001  (minioadmin / minioadmin)
```

Turn on `air_quality_etl` in the UI. To backfill a range:

```bash
docker compose exec airflow airflow dags backfill air_quality_etl -s 2026-11-01 -e 2026-11-30
```

### Using real AWS S3

Create a bucket (e.g. in `ap-south-1`), then put this in a `.env` file next to `docker-compose.yml`:

```
AQ_S3_BUCKET=your-bucket
S3_ENDPOINT_URL=
AWS_ACCESS_KEY_ID=...
AWS_SECRET_ACCESS_KEY=...
AWS_DEFAULT_REGION=ap-south-1
```

The IAM user needs `s3:PutObject`, `s3:GetObject` and `s3:ListBucket` on that bucket.

## Run without Airflow

```bash
pip install -r requirements.txt
export AQ_DB_DSN=postgresql://aq:aq@localhost:5432/warehouse AQ_S3_BUCKET=your-bucket
python scripts/run_pipeline.py                                   # yesterday (IST)
python scripts/run_pipeline.py --start 2026-01-01 --end 2026-03-31
python scripts/run_pipeline.py --date 2026-12-10 --mode synthetic   # offline demo data
```

`--mode synthetic` (or `AQ_SOURCE_MODE=synthetic`) produces realistic fake data in the exact
API format, which is useful for demos without internet access.

## Tests

```bash
pip install -r requirements-dev.txt
pytest                                                  # unit tests (S3 mocked with moto)
AQ_TEST_DB_DSN=postgresql://aq:aq@localhost:5432/warehouse pytest   # + PostgreSQL integration
```

The integration tests run the full pipeline twice to prove it's idempotent, confirm that a
batch with low city coverage is stopped by the gate without touching the fact table, and
confirm that incomplete rows are quarantined.

## Analysis

`sql/analysis.sql` contains: a city ranking by PM2.5 and share of "Poor or worse" days, seasonal
profiles per city, the winter-to-monsoon pollution ratio, monthly trends with month-over-month
change, a 7-day rolling AQI, AQI category distribution, dominant pollutant by season,
weekday vs weekend NO2, the worst city-days on record, and pipeline DQ health.

## Data source

[Open-Meteo Air Quality API](https://open-meteo.com/en/docs/air-quality-api) (CAMS model data,
free, no API key, CC BY 4.0). Concentrations are in µg/m³. AQI uses India's CPCB National AQI
breakpoints. Modelled values are good for trends but are not official CPCB station readings.
