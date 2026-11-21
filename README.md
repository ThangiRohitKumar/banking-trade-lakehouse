# Banking Trade Lakehouse: Bronze → Silver → Gold

A complete, **100% free** data engineering project. It takes messy trade files from three regional banking desks (US, EU, APAC), lands them in a data lake, cleans them, and turns them into daily business reports. You only need Docker. There are no cloud accounts and no paid services.

**Stack:** PySpark 3.5 · Delta Lake 3.2 · MinIO (S3-compatible storage) · Docker Compose

**Skills it practises:** medallion layering, `dropDuplicates()`, `row_number()` window functions, type casting, data quality checks, quarantine tables.

---

## 1. The story (read this first)

You are a data engineer at a global bank. Every day three trading desks send you a CSV of their trades:

| Desk | Date format | Decimal | Separator | Currencies |
|------|-------------|---------|-----------|------------|
| 🇺🇸 US | `11/09/2026 14:05:00` (MM/dd/yyyy) | `101.25` | `,` | USD |
| 🇪🇺 EU | `09/11/2026 14:05:00` (dd/MM/yyyy) | `101,25` | `;` | EUR, GBP |
| 🌏 APAC | `2026-11-09 14:05:00` (yyyy-MM-dd) | `101.25` | `,` | JPY, SGD, HKD |

The files are messy, as real ones are:

- **Duplicate lines:** the upstream system sometimes sends the same trade twice.
- **Amended trades:** a trade is corrected later (new quantity), so the same `trade_id` appears again with a later `updated_at`.
- **Broken rows:** a missing `trade_id`, or a `quantity` of `"abc"`.
- **Inconsistent text:** `" buy "`, `"Sell"`, `"SELL"`.
- **Three date formats, comma decimals and six currencies.**

Management wants one clean answer each morning: *"How much did each region trade per day, per asset class, in USD?"*

## 2. Architecture

```mermaid
flowchart LR
    G[generate_data.py<br/>fake US / EU / APAC CSVs] --> L[(data/landing<br/>raw CSV files)]
    L --> B[BRONZE<br/>raw, all strings<br/>+ lineage columns]
    B --> S[SILVER<br/>typed · validated<br/>deduped · USD]
    B -.bad rows.-> Q[SILVER quarantine<br/>rejected rows]
    S --> GD[GOLD<br/>daily aggregates]
    GD --> C{quality checks<br/>asserts}
    C --> D[dashboard.py<br/>HTML page]
    D --> DB[lakehouse/dashboard/index.html<br/>served by MinIO]
    subgraph MinIO bucket: s3a://lakehouse  (Delta Lake format)
      B
      S
      Q
      GD
    end
```

### Why three layers? (the medallion architecture)

| Layer | Question it answers | Rule |
|-------|--------------------|------|
| **Bronze** | "What exactly did we receive?" | Store everything **as-is**. Never fails, never loses data. All columns are strings. |
| **Silver** | "What is actually true?" | Clean, cast types, remove duplicates, keep the latest version of each trade. One row = one real trade. |
| **Gold** | "What does the business need?" | Small, aggregated, ready for dashboards and reports. |

If a bug in Silver is found next month, you can **rebuild Silver and Gold from Bronze** because the raw data was never changed. That is the main reason for the layering.

### What each tool does

- **PySpark** is the processing engine. It reads, transforms and writes data in parallel. Here it runs in `local[*]` mode, using every CPU core of one machine.
- **Delta Lake** is a file format on top of Parquet. It adds ACID transactions, schema enforcement and *time travel* (reading old versions of a table). A Delta table is just a folder of Parquet files plus a `_delta_log/` folder.
- **MinIO** is a free, open-source server that speaks the **Amazon S3 API**. Spark writes to `s3a://lakehouse/...` exactly as it would write to AWS S3, so the same code runs on real S3 by changing one endpoint.

## 3. Project layout

```
project1-lakehouse/
├── docker-compose.yml     # MinIO + bucket creation + Spark job
├── Dockerfile             # Python 3.11 + Java 17 + PySpark + Delta
├── requirements.txt
├── data/landing/          # generated CSVs appear here (created on first run)
└── src/
    ├── generate_data.py   # Step 0: fake trade CSVs with deliberate dirt
    ├── spark_session.py   # Spark + Delta + MinIO config, table paths
    ├── bronze.py          # Step 1: raw ingest
    ├── silver.py          # Step 2: clean / cast / dedupe
    ├── gold.py            # Step 3: daily aggregates
    ├── dashboard.py       # Step 5: Gold → one self-contained HTML dashboard
    ├── compare_runs.py    # Step 6: what changed since the last run (Delta time travel)
    └── run_pipeline.py    # runs everything + data quality checks
```

## 4. Run it (about 5 minutes the first time)

**Prerequisite:** [Docker Desktop](https://www.docker.com/products/docker-desktop/), which is free for personal use. Start it and wait until it says it is running.

```powershell
cd project1-lakehouse
```

```powershell
docker compose up --build spark
```

To run it in the background instead, use `docker compose up -d --build`, then `docker compose logs -f spark` to watch.

That single command:
1. starts MinIO (the `pgsty/minio` image, a maintained open-source MinIO build, because the official `minio/minio` images are no longer on Docker Hub),
2. creates the `lakehouse` bucket,
3. builds the Spark image,
4. runs the whole pipeline: generate → bronze → silver → gold → checks.

The first run downloads Spark's S3 connector jars (about 300 MB). Later runs use the cache and are much faster.

**Open the dashboard:** <http://localhost:9000/lakehouse/dashboard/index.html>

It is one page that anyone can read without knowing Spark: headline numbers, daily volume by region, what was traded, how the raw data was cleaned, and the full Gold table. Hover any bar for the exact figure. It follows your system's light or dark mode.

**Run it again after changing code or data:** `docker compose up -d --force-recreate spark dashboard-publish`. Without `--force-recreate`, Compose sees the finished job from last time and does nothing.

**Look at the lake:** open <http://localhost:9001> and log in with `minioadmin` / `minioadmin`. Browse `lakehouse/bronze`, `silver`, `gold`. Each table is a folder of `.parquet` files plus a `_delta_log`.

**Run one layer only:**

```powershell
docker compose run --rm spark python silver.py
```

**Stop everything** (add `-v` to also delete the lake data):

```powershell
docker compose down
```

## 5. Expected output

The data is seeded, so you should see exactly these numbers:

```
wrote   5400 rows -> data/landing/trades_us_batch1.csv
wrote   5400 rows -> data/landing/trades_eu_batch1.csv
wrote   5400 rows -> data/landing/trades_apac_batch1.csv
[bronze] 16200 raw rows from batches {1: 16200} -> s3a://lakehouse/bronze/trades
[silver] {'bronze': 16200, 'quarantined': 150, 'exact_dupes_removed': 450, 'old_versions_removed': 600, 'silver': 15000}
[gold] 63 daily summary rows -> s3a://lakehouse/gold/daily_trade_summary
[checks] all passed  (silver total = 6,700,475,452.20 USD)
```

**Read the numbers like a story:** 16,200 raw lines arrived. 150 were broken and went to quarantine. 450 were exact duplicates (`dropDuplicates`). 600 were older versions of amended trades (`row_number`). That leaves **15,000 real trades**, exactly the 3 × 5,000 the generator created. Gold has 63 rows: 7 days × 3 regions × 3 asset classes.

Sample of the Gold table:

| trade_date | region | asset_class | trade_count | total_notional_usd | buy_notional_usd | sell_notional_usd | net_flow_usd | active_traders |
|---|---|---|---|---|---|---|---|---|
| 2026-11-09 | APAC | BOND | 122 | 1,467,623.69 | 564,144.62 | 903,479.07 | -339,334.45 | 25 |
| 2026-11-09 | APAC | EQUITY | 434 | 48,102,652.82 | 22,197,042.57 | 25,905,610.25 | -3,708,567.68 | 25 |
| 2026-11-09 | EU | EQUITY | 440 | 52,248,335.67 | 22,628,587.92 | 29,619,747.75 | -6,991,159.83 | 25 |

The quarantine table keeps the rejects, for example `APAC-0002591-BAD` with quantity `NULL` (it was `"abc"`), and a row whose `trade_id` was empty.

### Run without Docker (Linux, macOS or WSL)

If Docker is unavailable, you can run the same code against a local folder instead of MinIO. You need Python 3.9+ and Java 17:

```bash
pip install pyspark==3.5.3 delta-spark==3.2.1
cd src
LAKE_ROOT=file:///tmp/lake LANDING_DIR=$PWD/../data/landing python3 run_pipeline.py
```

Only the storage changes (`LAKE_ROOT`); every transformation is identical. On native Windows, use WSL for this, because Spark on Windows needs extra Hadoop binaries (`winutils.exe`).

## 6. The code, layer by layer

### Step 0: Generate the data (`generate_data.py`)

Plain Python, standard library only. It writes 5,000 base trades per region over 7 days, then injects the dirt: about 4% amended trades, 3% exact duplicates and 1% broken rows. `random.seed(42)` makes every run produce identical data, so your numbers will match the ones above. Change `ROWS_PER_REGION` to scale it up.

### Step 1: Bronze (`bronze.py`)

```python
spark.read.option("header", True).option("sep", sep)
     .option("inferSchema", False)            # everything stays a string
     .csv(f"file://{LANDING}/trades_{region}_batch*.csv")       # every batch landed so far
     .withColumn("region", F.lit(region.upper()))
     .withColumn("_source_file", F.col("_metadata.file_path"))   # lineage
     .withColumn("_batch", ...)                                   # batch number from the file name
     .withColumn("_ingested_at", F.current_timestamp())
```

**Why strings only?** If Bronze tried to read `quantity` as an integer, the row `"abc"` would break the load or turn silently into `NULL`, and you would lose the evidence. Bronze's job is to keep a faithful copy.

### Step 2: Silver (`silver.py`), where most of the learning is

**a) Type casting with region-specific formats**

```python
# EU sends "101,25" → replace the comma, then cast. try_cast turns garbage into NULL instead of crashing
F.expr("try_cast(replace(price, ',', '.') AS DECIMAL(18,4))")

# each region has its own date pattern
F.when(region == "US",   F.to_timestamp(col, "MM/dd/yyyy HH:mm:ss"))
 .when(region == "EU",   F.to_timestamp(col, "dd/MM/yyyy HH:mm:ss"))
 .when(region == "APAC", F.to_timestamp(col, "yyyy-MM-dd HH:mm:ss"))
```

Money uses `DECIMAL`, never `FLOAT`. Floats cannot store `0.1` exactly, and banks reconcile to the cent.

**b) Validate and quarantine.** Rows that fail a rule (no `trade_id`, quantity not a positive number, unknown side or currency) are written to `silver/trades_quarantine` and are **not deleted**. An operations team can review them.

**c) `dropDuplicates()` removes exact copies**

```python
deduped = good.dropDuplicates()   # rows identical in every column → keep one
```

**d) `row_number()` keeps the latest version of each trade**

`dropDuplicates()` cannot handle amended trades, because the two versions differ in `quantity` and `updated_at`. A window function solves it:

```python
w = Window.partitionBy("trade_id").orderBy(F.col("updated_at").desc())
latest = df.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")
```

Read it as: *"group rows by trade_id, sort each group newest first, number them 1, 2, 3…, keep number 1."*

| trade_id | quantity | updated_at | rn | kept? |
|----------|----------|-----------|----|-------|
| US-0000042 | 200 | 10:45 | 1 | ✅ |
| US-0000042 | 100 | 10:05 | 2 | ❌ |

> **`dropDuplicates` vs `row_number`:** use `dropDuplicates()` when rows are *fully identical*. Use `row_number()` when rows share a key but differ, and you need a rule (latest, highest, first) to choose one. `dropDuplicates(["trade_id"])` would also give one row per id, but it keeps an **arbitrary** one, which could be the stale version.

**e) Enrich.** The trade is converted to USD with an FX table (`notional_usd = quantity × price × fx_to_usd`), and `trade_date` is added. Silver is partitioned by `trade_date`.

### Step 3: Gold (`gold.py`)

One `groupBy("trade_date", "region", "asset_class")` produces trade count, total quantity, total / buy / sell notional in USD, net flow, average trade size, and active traders and accounts.

### Step 4: Quality checks (`run_pipeline.py`)

The pipeline **fails** if any of these is false:
- no duplicate `trade_id` in Silver
- every Silver row has a USD notional
- `side` contains only `BUY` / `SELL`
- amended trades survived with their latest version
- Gold's total notional and trade count **reconcile exactly** with Silver

These checks are this project's tests. In a real team they would run in CI or a tool such as Great Expectations.

### Step 5: Dashboard (`dashboard.py` + `dashboard-publish`)

Gold is small (63 rows), so `dashboard.py` collects it into Python and writes **one HTML file** with hand-drawn SVG charts. It uses no JavaScript libraries and no internet, so the page never breaks. It also asserts that the dashboard's trade count equals Silver's before writing.

The `dashboard-publish` service then uses MinIO's `mc` client to:
1. upload the file to `lakehouse/dashboard/index.html` with `Content-Type: text/html`, so browsers render it instead of downloading it,
2. make **only the `dashboard/` folder** publicly readable (`mc anonymous set download`). Bronze, Silver and Gold stay private.

You can also find the file in the MinIO console: **Object Browser → lakehouse → dashboard → index.html**. A copy is kept on your machine at `data/dashboard/index.html`, so you can double-click it.

Chart colours are fixed per region (US blue, EU orange, APAC green) on every chart and come from a colour-blind-safe palette. Every chart also has a legend and text labels, so colour is never the only clue.

## 7. A second batch: how to read what changed between run 1 and run 2

Real pipelines run every day, and each day's data is different. This section lands a **second batch** and shows how to read what changed.

### What batch 2 contains

```powershell
$env:BATCH = "2"
```

```powershell
docker compose up -d --force-recreate spark dashboard-publish
```

`BATCH=2` makes the generator write `trades_<region>_batch2.csv` next to the batch 1 files. Per region, batch 2 has:

| Rows | What they are | What should happen |
|---|---|---|
| 5,000 | **New trades** for the next week (16–22 Nov), new `trade_id`s | New rows in Silver, new days in Gold |
| 250 | **Late corrections**: last week's trades re-sent with a new quantity and a newer `updated_at` | `row_number()` keeps the newer version, so **old days in Gold get restated** |
| 650 | The usual dirt (duplicates, same-week amendments, broken rows) | Removed or quarantined, as in batch 1 |

Bronze reads **every** batch file (`trades_*_batch*.csv`) and records the batch number in a `_batch` column. Silver therefore sees batch 1 and batch 2 together, and that's why a correction in batch 2 can replace a trade from batch 1.

### The key idea: every run is a saved Delta version

Each run overwrites Silver and Gold, but **Delta Lake never deletes the old data straight away.** Every write becomes a new numbered **version** of the table:

```
Gold version 0  ← run 1 (batch 1)    63 rows
Gold version 1  ← run 2 (batch 1+2) 126 rows
```

So "what changed between run 1 and run 2?" becomes "compare version 0 with version 1". That's **time travel**:

```python
spark.read.format("delta").option("versionAsOf", 0).load(GOLD)   # run 1, as it was
spark.read.format("delta").load(GOLD)                            # latest run
```

`compare_runs.py` does this automatically at the end of every pipeline run. To compare any two versions yourself:

```powershell
docker compose run --rm spark python compare_runs.py 0 1
```

### Reading the change report, step by step

This is the real output of run 2, explained part by part.

**① Pipeline summary: what came in, what was cleaned**

```
[bronze] 33150 raw rows from batches {1: 16200, 2: 16950}
[silver] {'bronze': 33150, 'quarantined': 300, 'exact_dupes_removed': 900, 'old_versions_removed': 1950, 'silver': 30000}
[gold] 126 daily summary rows
```

Bronze now holds both batches. `old_versions_removed` jumped from 600 to **1,950**: 600 same-week amendments from each batch, plus **750 late corrections** (250 × 3 regions). Silver has 30,000 trades, one per real trade.

**② Version history: which runs exist**

```
|version|timestamp          |operation|rows_written|
|1      |2026-11-21 11:15:01|WRITE    |126         |   ← run 2
|0      |2026-11-21 11:11:03|WRITE    |63          |   ← run 1
```

This is Delta's audit log (`DESCRIBE HISTORY`). Every run is listed with when it happened and how many rows it wrote. If a number ever looks wrong, this is where you start.

**③ Silver: what happened to each trade**

```
--- SILVER trades: version 0 -> 1 ---
  NEW         15,000     ← trade_ids that didn't exist in run 1 (next week's trades)
  CORRECTED      750     ← same trade_id, newer updated_at: the late corrections
  REMOVED          0     ← trades in run 1 that disappeared (should be 0; investigate if not)
  SAME        14,250     ← untouched trades (15,000 - 750)
```

The comparison joins the two versions on `trade_id` with a full outer join:
- a trade only in the new version is **NEW**,
- a trade only in the old version is **REMOVED**,
- a trade in both with a different `updated_at` is **CORRECTED**.

It also shows examples:

```
|trade_id    |trade_date|old_quantity|new_quantity|old_notional_usd|new_notional_usd|corrected_at       |
|APAC-0000002|2026-11-13|1000        |50          |25308.00        |1265.40         |2026-11-16 09:00:00|
```

Read it as: *trade APAC-0000002 happened on 13 Nov for 1,000 units. On 16 Nov the desk corrected it to 50 units, so its value dropped from $25,308 to $1,265.*

**④ Gold: what happened to the report**

```
--- GOLD daily summary: version 0 -> 1 ---
  NEW             63 rows    ← 7 new days × 3 regions × 3 asset classes
  CHANGED         63 rows    ← every old day was restated by at least one correction
  REMOVED          0 rows
  SAME             0 rows
  Total notional: 6,700,475,452.20 -> 13,710,765,022.46 USD  (delta +7,010,289,570.26)
```

```
|trade_date|region|asset_class|old_trades|new_trades|old_usd     |new_usd     |delta_usd   |
|2026-11-09|APAC  |INDEX      |146       |146       |594325572.62|557619414.26|-36706158.36|
```

Read it as: *the 9 Nov APAC index total that management saw after run 1 ($594.3M) is now $557.6M, $36.7M lower, because some of those trades were corrected later.* `old_trades` equals `new_trades` because a correction **replaces** a trade instead of adding one: the count stays the same and the value changes.

The script also checks that every row's `delta_usd` adds up exactly to the change in the grand total, so no money is lost in the comparison.

### Why this matters (the lesson)

| Question a manager asks | Where you find the answer |
|---|---|
| "Why did last Monday's number change?" | ④ Gold **CHANGED** rows, then ③ Silver **CORRECTED** trades for that date |
| "Did we lose any trades?" | ③ **REMOVED** must be 0 |
| "What did the report say before?" | Time travel: `versionAsOf` an older version |
| "When was each run, and how big was it?" | ② Version history |

**Re-run the same batch and nothing changes:** run `BATCH=2` again and you'll see `NEW 0, CORRECTED 0, SAME 30,000`. The pipeline is **idempotent**: the same input always produces the same output.

> **How long can you time travel?** Old versions stay readable until someone runs `VACUUM`, which by default deletes data files older than **7 days**. The history log (`DESCRIBE HISTORY`) is kept for 30 days, so a version can still be listed after its data is gone. For long-term audit history, store a copy of each Gold version or use Delta's Change Data Feed.
>
> **Going back a batch:** running with a smaller `BATCH` (for example `BATCH=1` after `BATCH=2`) deletes the higher-numbered batch files from `data/landing`, so the next run really contains only batches 1..N.

## 8. Try these exercises

1. **Batch 3:** run with `BATCH=3` and read the change report. Which days were restated this time?
2. **Incremental loads:** change Bronze from `overwrite` to `append`, then use Delta `MERGE` in Silver to upsert only changed trades instead of rebuilding everything.
3. **Real FX rates:** replace the static `FX_TO_USD` dict with a daily FX table joined on `trade_date`.
4. **A new region:** add `LATAM` with its own date format and currency in `generate_data.py`, `bronze.py` and `silver.py`.
5. **Query with SQL:** `spark.sql(f"SELECT * FROM delta.\`{GOLD}\` WHERE region = 'EU'")`.

## 9. Troubleshooting

| Problem | Fix |
|---------|-----|
| `failed to connect to the docker API` | Docker Desktop is not running. Start it and wait about a minute. |
| Port 9000 / 9001 already in use | Change the left-hand port in `docker-compose.yml`, e.g. `"19001:9001"`. |
| First run seems stuck on `:: resolving dependencies ::` | Spark is downloading jars from Maven. Give it a few minutes; it is cached afterwards. |
| `pull access denied for minio/minio` | The official MinIO images were withdrawn. This project already uses `pgsty/minio` and `pgsty/mc`; pull the latest version of this repo. |
| `ERROR Inbox: Ignoring error ... NullPointerException ... BlockManagerId` | A harmless Spark 3.5 startup message in local mode. Ignore it if `[checks] all passed` is printed. |
| `minio-init` logs `connection refused` once | Expected. It retries until MinIO is ready, then prints `Bucket created successfully`. |
| `NoSuchBucket` | The `minio-init` service did not run. Use `docker compose up --build spark` so its dependencies start. |
| Want to start from scratch | `docker compose down -v` deletes the lake; delete `data/` to regenerate the CSVs. |

## 10. Cost

**₹0 / $0.** Every component is open source (Apache Spark, Delta Lake, MinIO under AGPL) and runs on your laptop. The credentials `minioadmin` / `minioadmin` are local demo defaults. Never use them on a server exposed to the internet.
