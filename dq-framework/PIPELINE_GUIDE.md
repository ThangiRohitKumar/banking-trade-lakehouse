# How to build and test a data pipeline, step by step

This guide uses this project (`dq_pipeline`: NYC taxi → bronze → silver → gold, with a Great Expectations check after each layer) as the worked example.
The steps apply to any batch pipeline. `README.md` has the short version: run commands only.

---

## Part A: Building the pipeline

### Step 1. Write down the requirement before writing code
Answer these on paper first:

| Question | This project |
|---|---|
| What is the source and how often does it arrive? | Monthly NYC yellow-taxi parquet, pulled daily |
| Who consumes the output, and what do they need? | Analysts need daily trips, average fare, average tip and revenue |
| What is the grain of each table? | bronze/silver: 1 row = 1 trip. gold: 1 row = 1 day |
| What counts as "bad data"? | Missing pickup time or fare, negative or extreme fares and distances, wrong types |
| What happens when data is bad? | Stop the pipeline before bad data spreads, and alert on Slack |
| How fresh must it be? | Latest pickup no older than 2020 and not in the future |

The last three rows become your **data contract**. A data contract is the rules the data must follow, agreed between the people who produce it and the people who use it.

### Step 2. Profile the source data
Never write the rules from guesses. Look at the real numbers first:
```sql
-- run in DuckDB:  python -c "import duckdb; print(duckdb.sql('''...'''))"
SELECT COUNT(*)                                   AS rows,
       COUNT(*) - COUNT(passenger_count)          AS null_passengers,
       MIN(fare_amount), MAX(fare_amount),
       MIN(trip_distance), MAX(trip_distance),
       MIN(tpep_pickup_datetime), MAX(tpep_pickup_datetime)
FROM read_parquet('data/raw/nyc_taxi.parquet');
```
What profiling showed here, and the decision each finding drove:
- About 2.5% of `passenger_count` values are null, so the rule is "not null, `mostly=0.80`". Up to 20% nulls are allowed, and anything more fails.
- Fares go negative and above $10,000, so silver keeps only `0 < fare <= 500`.
- Distances reach thousands of miles, so silver keeps only `0 < distance <= 100`.
- The columns are named `tpep_*`, so bronze renames them to plain names.

### Step 3. Design the layers (medallion architecture)
| Layer | Job | Rule of thumb |
|---|---|---|
| **Bronze** | Raw copy, minimal change (renames only) | Lets you re-run silver and gold without downloading again |
| **Silver** | Clean: cast types, drop invalid rows | One row per real-world event, trustworthy types |
| **Gold** | Business aggregates | Small, ready for dashboards and reports |

Put a **quality check after every layer**. A failure then tells you exactly which step broke.

### Step 4. Build a reproducible environment
- **Pin every version** (`Dockerfile`: Airflow 2.9.3, GE 1.3.13, DuckDB 1.1.3). An unpinned upgrade broke this project once.
- **Check imports at build time:** `RUN pip install ... && python -c "import great_expectations, duckdb"`. A broken image then fails at build, not at 2 am.
- **One command to start everything:** `docker compose up -d --build`. Postgres holds Airflow's metadata. The DAGs, plugins, data and warehouse are mounted from your folder so you can edit them live.
- **No secrets in code:** the Slack URL comes from an env var or an Airflow Variable.

### Step 5. Write ingestion so it is safe to re-run
Look at `ingest()` in `dags/dq_pipeline.py`:
- **Idempotent:** `CREATE OR REPLACE TABLE` means running it twice gives the same result, never duplicates.
- **Atomic download:** it writes to `.part` and then renames, so a failed download never leaves a half file that looks complete.
- **Cached:** it skips the download if the file already exists, so retries are fast.
- **Test switch:** `params.inject_bad_rows` adds bad data on demand, so the failure path can be tested at any time (Part B, Test 6).

### Step 6. Write the transforms
- Do it in SQL: it is readable, and DuckDB runs it fast.
- Silver uses **explicit casts** plus a `WHERE` that drops invalid rows. Gold uses `GROUP BY` day.
- Each transform reads only from the layer before it, never from the raw file.

### Step 7. Write the data contract as code (Great Expectations)
`dags/dq_suites.py` holds one suite per layer:

| Layer | Checks | Why |
|---|---|---|
| Bronze | Exact column list and order; no nulls in pickup time or fare; passenger count `mostly=0.80` | Catches schema drift and broken extracts early |
| Silver | Value ranges for fare, distance and passengers; timestamp type; max pickup between 2020 and 2026 (freshness) | Proves the cleaning worked |
| Gold | Row count between 1 and 10M; mean of `avg_fare` between $5 and $50 | Catches empty outputs and broken aggregations |

Tips:
- Take the thresholds from Step 2's profiling, not from guesses.
- Use **full datetimes** in date checks (`"2020-01-01T00:00:00"`). A bare date can't be compared with pandas timestamps. That was a real bug here.
- Keep the suites in code and save them with `add_or_update`, so the stored JSON always matches the code.

### Step 8. Wire checks into the DAG so failure stops the pipeline
- `run_checkpoint()` **raises** when a check fails. That marks the task FAILED, and Airflow skips everything downstream (`upstream_failed`).
- Import Great Expectations **inside** the task, not at the top of the DAG file. The import takes about 15 s, and Airflow kills DAG files that take more than 30 s to parse.
- Dependency chain: `ingest >> ge_bronze >> transform_silver >> ge_silver >> aggregate_gold >> ge_gold`

### Step 9. Set the orchestration options deliberately
| Setting | Value | Reason |
|---|---|---|
| `retries` / `retry_delay` | 1 / 1 min | Rides out a network blip. Real bad data still fails |
| `max_active_runs` | 1 | DuckDB allows only one writer at a time |
| `catchup` | False | Don't backfill every day since `start_date` |
| `schedule` | `@daily` | Matches the requirement |
| `on_failure_callback` | `slack_fail_alert` | A person hears about failures without watching the UI |

### Step 10. Add alerting and reporting
- `plugins/slack_alert.py` posts the DAG, task and error to Slack. With no webhook set it **logs** the alert, so the pipeline still works locally.
- Data Docs (the Great Expectations HTML report) are rebuilt on every check run. They give you a browsable history of every validation.

### Step 11. Document it
The README covers how to run, how to test, how to reset and what each file does. If someone new can't run it in 10 minutes, the docs aren't finished.

---

## Part B: Testing the pipeline

Test from the cheapest check to the most realistic one. Each level catches different bugs.

### Test 1. Static check: does the DAG even load?
```bash
docker compose exec airflow airflow dags list-import-errors   # expect: "No data found"
docker compose exec airflow airflow dags list | grep dq_pipeline
```
Catches syntax errors, bad imports and slow top-level code.

### Test 2. One task in isolation
```bash
docker compose exec airflow airflow tasks test dq_pipeline ingest 2026-11-30
docker compose exec airflow airflow tasks test dq_pipeline ge_bronze 2026-11-30
```
This runs a single task with no scheduler and records nothing in the database. It's the fastest way to debug one step.

### Test 3. Whole DAG in one process
```bash
docker compose exec airflow airflow dags test dq_pipeline 2026-11-30
```
All 6 tasks run in order in your terminal, and you should see 6 `Marking task as SUCCESS` lines.
⚠️ When a task fails and is waiting to retry, `dags test` **keeps looping** with "No tasks to run". Press Ctrl+C and use Test 4 for failure cases.

### Test 4. Happy path through the real scheduler
```bash
docker compose exec airflow airflow dags trigger dq_pipeline -r happy_1
docker compose exec airflow airflow tasks states-for-dag-run dq_pipeline happy_1 -o plain
```
Expected result: all 6 tasks `success`. Each `ge_*` log ends with a line like
`silver_checkpoint: rows=... success=True failed=[]`.
In the UI (http://localhost:8080, admin/admin), open **dq_pipeline → Grid**. All boxes should be green.

### Test 5. Check the data itself, not just the task colours
A green task only means "no exception". Check that the numbers make sense:
```bash
docker compose exec airflow python -c "
import duckdb; c = duckdb.connect('/opt/airflow/duckdb/warehouse.duckdb', read_only=True)
print(c.sql('''SELECT (SELECT COUNT(*) FROM bronze_trips) bronze,
                      (SELECT COUNT(*) FROM silver_trips) silver,
                      (SELECT SUM(total_trips) FROM gold_metrics) gold_trips,
                      (SELECT COUNT(*) FROM gold_metrics) gold_days'''))"
```
Reconciliation rules (each must hold):
- `silver <= bronze`: cleaning only removes rows.
- `bronze - silver` is a small share (about 3–7%). A big drop means a broken filter.
- `gold_trips == silver`: aggregation lost nothing.
- `gold_days` is about the number of days in the source month.

### Test 6. Failure path: does the contract really stop bad data?
```bash
docker compose exec airflow airflow dags trigger dq_pipeline -r bad_1 --conf '{"inject_bad_rows": true}'
# wait ~1.5 min (one retry), then:
docker compose exec airflow airflow tasks states-for-dag-run dq_pipeline bad_1 -o plain
```
| Task | Expected state |
|---|---|
| ingest | success |
| ge_bronze | **failed**, after 1 retry |
| transform_silver, ge_silver, aggregate_gold, ge_gold | **upstream_failed** |

The `ge_bronze` log must show
`Failed expectations: ['expect_column_values_to_not_be_null(pickup_datetime)', 'expect_column_values_to_not_be_null(fare_amount)']`.
**Afterwards, run Test 4 again**, because `bronze_trips` still holds the 1,000 bad rows.

### Test 7. Alerting
1. Without a webhook, the `ge_bronze` log from Test 6 contains `SLACK ALERT (no SLACK_WEBHOOK_URL set, not sent)` followed by the message.
2. With a webhook: create a Slack incoming webhook. Set it under **Admin → Variables → `SLACK_WEBHOOK_URL`**, or run `SLACK_WEBHOOK_URL=... docker compose up -d`. Repeat Test 6, and the message should arrive in your channel.

### Test 8. Report
Open `great_expectations/gx/uncommitted/data_docs/local_site/index.html`. Each run is listed with pass or fail for each expectation and the values it observed.

### Test 9. Idempotency: same input, same output
Trigger `happy_2` and run Test 5 again. The counts must be **identical** to `happy_1`. Changed counts mean a step appends instead of replacing.

### Test 10. Clean slate
```bash
docker compose down -v
rm -rf duckdb/warehouse.duckdb great_expectations/gx/uncommitted data/raw/*
docker compose up -d --build     # then Test 4 again: proves it works from zero
```

### Testing checklist
- [ ] DAG imports with no errors (Test 1)
- [ ] Happy run: 6/6 success (Test 4)
- [ ] Row counts reconcile across layers (Test 5)
- [ ] Bad data stops at bronze, downstream skipped (Test 6)
- [ ] Alert logged or delivered (Test 7)
- [ ] Data Docs show the runs (Test 8)
- [ ] Re-run gives identical counts (Test 9)
- [ ] Works from a clean slate (Test 10)

---

## Troubleshooting (problems hit while building this project)
| Symptom | Cause | Fix |
|---|---|---|
| DAG missing from the UI, "timeout" import error | GE imported at the top of the DAG file (about 15 s) | Import it inside the task function |
| `Cannot compare Timestamp with datetime.date` | Bare date string in `ExpectColumnMaxToBeBetween` | Use the full `YYYY-MM-DDTHH:MM:SS` form |
| Column-list check fails on real data | Source uses `tpep_pickup_datetime` | Rename in bronze `SELECT` |
| Silver range check fails | Extreme fares and distances in the raw data | Filter them in silver (`<= 500`, `<= 100`) |
| SSL errors in the GE logs | GE usage analytics calling home | `GX_ANALYTICS_ENABLED=false` |
| `numpy.dtype size changed` | numpy 2 installed under pandas 2.1 | Use the pinned image, or `pip install "numpy<2"` |
| A run stays `queued` forever | Another run is still `running` (`max_active_runs=1`) | Finish it or mark it failed in the UI |
| `git status` shows changed `gx/expectations/*.json` after a run | GE gives each expectation a new random id on save | Harmless. Discard with `git checkout -- great_expectations/gx/expectations` |
| `dags test` loops "No tasks to run" | A task is waiting to retry | Ctrl+C. Use trigger + scheduler (Test 4/6) |

---

## Latest test results (2026-11-30)
These ran in a cloud sandbox without Docker. The setup was Airflow 2.9.3, GE 1.3.13 and DuckDB 1.1.3 in a Python 3.11 venv, a local scheduler, and 200,000 synthetic rows in the Jan-2023 schema with dirty rows mixed in. The real data download was blocked there.

| Test | Result |
|---|---|
| 1 Import check | No import errors |
| 3 `dags test` | 6/6 success. bronze 200,000 → silver 194,415 → gold 3 days |
| 4 Scheduler happy run | 6/6 success |
| 5 Reconciliation | bronze 200,000, silver 194,415 (2.8% dropped), gold_trips 194,415 = silver, 3 gold days (synthetic data covers about 2.3 days) |
| 6 Bad-data run | ingest success, ge_bronze failed after 1 retry (null pickup time and fare), 4 downstream upstream_failed |
| 7 Alert | `SLACK ALERT` logged with DAG, task and failed expectations (no real webhook tested) |
| 8 Data Docs | `index.html` generated, with one page per validation |
| 9 Idempotency | Second happy run gave 6/6 success with identical counts (200,000 / 194,415 / 194,415 / 3) |

Earlier desktop runs with the real 3M-row file in Docker gave the same pass and fail pattern: bronze about 3M rows, silver about 2.8M, gold 35 days.
