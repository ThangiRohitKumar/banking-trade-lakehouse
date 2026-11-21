# Project #4 — Data quality framework (Great Expectations + Airflow + DuckDB)

```
                  ┌──────────── Airflow DAG: dq_pipeline (@daily) ────────────┐
NYC taxi parquet ─▶ ingest ─▶ ge_bronze ─▶ transform_silver ─▶ ge_silver ─▶ aggregate_gold ─▶ ge_gold
 (auto-downloaded)    │          │                 │               │               │             │
                      ▼          ▼                 ▼               ▼               ▼             ▼
                  bronze_trips  schema +       silver_trips    ranges, types,  gold_metrics  row count,
                  (DuckDB)      completeness   (DuckDB)        freshness       (DuckDB)      mean avg_fare
                                 │                                 │                             │
                                 └──── any failure ──▶ task FAILED ──▶ on_failure_callback ──▶ Slack
                                 └──── every run ────▶ GE Data Docs (HTML report)
```

| Path | What it is |
|---|---|
| `docker-compose.yml`, `Dockerfile` | Postgres (Airflow metadata) + Airflow 2.9.3 with GE 1.3 and DuckDB |
| `dags/dq_pipeline.py` | The DAG: ingest → bronze/silver/gold, each followed by a GE checkpoint |
| `dags/dq_suites.py` | The three expectation suites (the data contract) and the checkpoint runner |
| `plugins/slack_alert.py` | `on_failure_callback`; logs the alert if no webhook is set |
| `great_expectations/gx/` | Created on first run: suites, checkpoints, validation results, Data Docs |
| `duckdb/warehouse.duckdb` | Created on first run |

Suites are defined in code and saved with `add_or_update` on every run, so the JSON under
`great_expectations/gx/expectations/` always matches `dq_suites.py`. You don't need to run `great_expectations init`.

## Run it

```powershell
docker compose up -d --build
```
Open http://localhost:8080 (admin / admin). The DAG starts unpaused, so the scheduler queues one run on its own.
The first `ingest` downloads about 48 MB (3M rows of yellow taxi data from Jan 2023).

## Test 1 — happy path (everything green)

```powershell
docker compose exec airflow airflow dags trigger dq_pipeline -r happy_1
```
```powershell
docker compose exec airflow airflow tasks states-for-dag-run dq_pipeline happy_1 -o plain
```
(Run IDs must be unique, so use `happy_2` and so on for later runs.)
Or in the UI, open **dq_pipeline → Grid**. All 6 tasks should go green. Each `ge_*` task log ends with a line like
`silver_checkpoint: rows=2.8M success=True failed=[]`.

## Test 2 — failure path (the contract catches bad data)

```powershell
docker compose exec airflow airflow dags trigger dq_pipeline --conf '{\"inject_bad_rows\": true}'
```
(In the UI: **Trigger DAG w/ config** → `{"inject_bad_rows": true}`.)

`ingest` adds 1,000 rows with a NULL `pickup_datetime` and `fare_amount`. Expected result:
- `ge_bronze` goes **failed** after 1 retry (about 1 minute), with
  `Failed expectations: ['expect_column_values_to_not_be_null(pickup_datetime)', 'expect_column_values_to_not_be_null(fare_amount)']`
- the downstream tasks go **upstream_failed**, so bad data never reaches silver or gold
- the `ge_bronze` log shows `SLACK ALERT ... DQ Pipeline FAILED` (or the message lands in Slack, see below)

## Test 3 — Slack alert

Create a free Slack incoming webhook, then either set it in **Admin → Variables** as `SLACK_WEBHOOK_URL`, or:
```powershell
$env:SLACK_WEBHOOK_URL="https://hooks.slack.com/services/..."; docker compose up -d
```
Re-run Test 2. You should get the alert in your channel.

## Test 4 — HTML report (Data Docs)

Open `great_expectations/gx/uncommitted/data_docs/local_site/index.html` in your browser. It lists every validation run,
with pass/fail for each expectation and the values it observed.

## Inspect the warehouse

```powershell
docker compose exec airflow python -c "import duckdb; c=duckdb.connect('/opt/airflow/duckdb/warehouse.duckdb', read_only=True); print(c.sql('select * from gold_metrics order by trip_date limit 5'))"
```

## Reset

```powershell
docker compose down -v
```
Also delete `duckdb/warehouse.duckdb` and `great_expectations/gx` for a clean slate.

## Interview talking points
- **Testing vs observability:** GE asserts things at one point in time. Observability tracks trends over time (for example, row count drifting 20% in 7 days). Tools for that: Elementary, Monte Carlo.
- **Data contract:** schema, nullability, freshness and volume bounds agreed between producer and consumer. `dq_suites.py` is that contract in code.
- **Checkpoint vs SQL assertion:** a checkpoint gives structured per-expectation results, metadata and an HTML Data Docs site.
- **`mostly`:** a pass threshold. `mostly=0.80` on `passenger_count` lets up to 20% nulls through; real Jan-2023 data has about 2.5%.
- **Hard vs soft fail:** the pipeline stops only because `run_checkpoint` raises. You could log and alert instead, depending on how critical each layer's SLA is.
- **Scaling to prod:** DuckDB → Snowflake/Redshift (GE SQL data source), local Airflow → MWAA/Astronomer, GE stores → S3.
- **Design choice:** tables are pulled into pandas for validation (simple, and fine for about 3M rows). At warehouse scale, switch to `context.data_sources.add_snowflake(...)` so the checks run as SQL where the data lives.
