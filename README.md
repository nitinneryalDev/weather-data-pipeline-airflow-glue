# Weather Data Pipeline: Airflow 3 + AWS Glue 6.0

A small but complete batch data pipeline. Daily weather files land in S3, get cleaned by a Spark job on AWS Glue, are quality-checked, verified with Athena, and the team is notified by email. Apache Airflow (Astro) runs the whole thing, one date at a time.

The input data is **deliberately dirty** (bad numbers, missing cities, duplicates), so every stage has a real job to do.

---

## Table of contents

1. [What this project does](#1-what-this-project-does)
2. [Mind map](#2-mind-map)
3. [Architecture](#3-architecture)
4. [Tech stack](#4-tech-stack)
5. [Repository structure](#5-repository-structure)
6. [The data](#6-the-data)
7. [Cleaning rules](#7-cleaning-rules)
8. [Pipeline stages in detail](#8-pipeline-stages-in-detail)
9. [AWS resources](#9-aws-resources)
10. [Security and IAM](#10-security-and-iam)
11. [Build it yourself, step by step](#11-build-it-yourself-step-by-step)
12. [Rerun, idempotency and backfill](#12-rerun-idempotency-and-backfill)
13. [Problems I hit and how I fixed them](#13-problems-i-hit-and-how-i-fixed-them)
14. [Cost control and cleanup](#14-cost-control-and-cleanup)
15. [Key concepts glossary](#15-key-concepts-glossary)
16. [Design decisions and why](#16-design-decisions-and-why)
17. [Interview questions this project can answer](#17-interview-questions-this-project-can-answer)
18. [Status and next steps](#18-status-and-next-steps)

---

## 1. What this project does

**In one line:** raw daily weather CSV in S3, clean Parquet out, with a quality gate and an email at the end.

For one date (for example `2026-12-09`) the DAG does this:

1. Waits until that day's raw file exists in S3.
2. Tells the Glue Data Catalog about the new raw partition (crawler).
3. Runs a Spark job that removes duplicates, rejects bad rows and fixes small problems.
4. Writes good rows as **Parquet** (curated) and bad rows as **CSV** (rejected, kept for inspection).
5. Tells the Data Catalog about the new curated partition (crawler).
6. Runs Glue **Data Quality** rules on the curated table. If a rule fails, the DAG fails.
7. Runs an **Athena** SQL query to prove the data is queryable and counts rows.
8. Logs a summary and sends an **SNS email**.

Every run handles **exactly one date** and touches **only that date's folders**, so runs are safe to repeat.

### Results at a glance

| Check | Result |
|-------|--------|
| Dates processed | `2026-12-08`, `2026-12-09`, `2026-12-10` |
| Rows per date | 23 raw, 20 unique, 4 rejected, **16 curated** |
| Data Quality | 6 of 6 rules pass |
| Rerun safety | Same date run many times, still 16 rows and 1 file per folder |
| Backfill | 3 runs (`12-08` to `12-10`), all Success |
| Partitions in `r1_db.curated` | 3 (one per date) |
| Glue size | 2 workers, type G.1X |

### Quick start

You need: Docker, the Astro CLI, the AWS CLI, and an AWS account where you may create the resources in [section 9](#9-aws-resources).

```bash
# 1. Put your AWS keys in .env (never commit this file), see Step 1 for the format
# 2. Start Airflow locally
astro dev start
# 3. Open http://localhost:8080, open the DAG r1_weather_pipeline
# 4. Trigger it once and type a date (for example 2026-12-08) in the dt field,
#    or use the Backfill form for a date range
# 5. Stop Airflow when idle
astro dev stop
```

The AWS side (bucket, crawlers, Glue job, ruleset, IAM, SNS) must exist first. [Section 11](#11-build-it-yourself-step-by-step) walks through it.

---

## 2. Mind map

GitHub renders this diagram automatically.

```mermaid
mindmap
  root((Weather Pipeline))
    Source data
      Daily CSV per city
      Folder per date dt=YYYY-MM-DD
      Deliberately dirty
        NA temperature
        Humidity above 100
        Empty city
        Duplicate rows
        Negative rain
    Storage S3
      raw
      curated Parquet
      rejected CSV
      scripts
      athena-results
    Glue
      Data Catalog database r1_db
      Raw crawler
      Curated crawler
      Spark job r1_clean
        Glue 6.0
        2 workers G.1X
      Data Quality ruleset
    Airflow Astro
      S3 sensor
      Crawler operators
      Glue job operator
      DQ operator
      Athena operator
      TaskFlow task
      SNS operator
      dt param or ds picks the date
      Backfill form for past dates
    Quality
      Cleaning rules
      DQDL rules
      Athena row counts
    Safety
      Least privilege IAM
      Secrets only in .env
      Overwrite per partition
    Operations
      Rerun is idempotent
      Backfill by date
      Retries for network errors
      Delete resources after use
```

---

## 3. Architecture

```mermaid
flowchart LR
    A[Raw CSV<br/>s3 r1/raw/dt=DATE] --> B[S3 sensor<br/>wait_for_raw]
    B --> C[Raw crawler<br/>crawl_raw]
    C --> D[Glue job r1_clean<br/>clean_job]
    D --> E[Curated Parquet<br/>r1/curated/dt=DATE]
    D --> F[Rejected CSV<br/>r1/rejected/dt=DATE]
    E --> G[Curated crawler<br/>crawl_curated]
    G --> H[Data Quality<br/>dq_check]
    H --> I[Athena query<br/>athena_verify]
    I --> J[Log summary<br/>notify_log]
    J --> K[SNS email<br/>notify_sns]
```

**Division of work:**

| Part | Job |
|------|-----|
| Airflow | Decides *when* and in *what order*. Does no data work itself. |
| Glue crawler | Records schema and partitions in the Data Catalog. Never changes data. |
| Glue Spark job | The only place data is actually transformed. |
| Glue Data Quality | Checks the output against rules. |
| Athena | Lets us query the curated data with SQL. |
| SNS | Sends the final email. |

---

## 4. Tech stack

- **Orchestration:** Apache Airflow 3 on Astro Runtime 3.4 (runs locally in Docker with the Astro CLI)
- **Processing:** AWS Glue 6.0 (Spark, Python 3), PySpark
- **Storage:** Amazon S3 (raw CSV, curated Parquet)
- **Catalog and quality:** AWS Glue Data Catalog, Glue Data Quality (DQDL)
- **Query:** Amazon Athena
- **Notification:** Amazon SNS (email)
- **Airflow provider:** `apache-airflow-providers-amazon`
- **Region:** `ap-southeast-2` (Sydney)

---

## 5. Repository structure

```text
.
├── dags/
│   └── r1_weather_pipeline.py     # The Airflow DAG (8 tasks)
├── include/
│   ├── generate_weather.py        # Makes the dirty sample CSV for any date
│   ├── r1_clean.py                # Glue (PySpark) cleaning job
│   └── r1_weather_dq.dqdl         # Data Quality rules (DQDL)
├── docs/images/                   # Screenshots used in this README
├── data/raw/dt=YYYY-MM-DD/        # Generated sample files (local copy)
│   └── weather.csv
├── requirements.txt               # Python packages for Airflow (Amazon provider)
├── packages.txt                   # OS packages (empty)
├── Dockerfile                     # Astro Runtime image
├── tests/                         # Astro default DAG tests
├── CLAUDE.md                      # Project notes and naming rules
└── REFERENCE.md                   # Learning notes and concept map
```

**Not in the repo on purpose:** `.env` (AWS keys), backups of it, and local screenshots. See [Security](#10-security-and-iam).

---

## 6. The data

One file per day: `weather.csv`, stored under a date folder (a **partition**).

| Column | Type | Meaning |
|--------|------|---------|
| `city` | string | City name |
| `date` | string | The day of the reading |
| `temperature_c` | double (after cleaning) | Temperature in Celsius |
| `humidity` | int | Relative humidity, valid range 0 to 100 |
| `rain_mm` | double | Rainfall in mm, cannot be negative |

`include/generate_weather.py` creates 20 cities plus deliberate problems. The random generator is **seeded with the date**, so the same date always gives the same file.

### Dirty rows added on purpose (per date)

| Problem | How many | Example |
|---------|----------|---------|
| Temperature is text `NA` | 2 | `NA` instead of `24.3` |
| Humidity above 100 | 2 | `130`, `250` |
| City is empty | 2 | `""` |
| Negative rain | 2 | `-5.0`, `-12.3` |
| Exact duplicate rows | 3 | the same row repeated |

### Expected numbers for every date

```text
23 raw rows
 - 3 duplicates removed      -> 20 unique rows
 - 4 rejected (bad humidity or negative rain)
 = 16 curated rows   (14 have a city, 14 have a temperature)
```

---

## 7. Cleaning rules

Applied in this order by `include/r1_clean.py`:

| # | Rule | Action | Why |
|---|------|--------|-----|
| 1 | Exact duplicate rows | Keep one copy (`dropDuplicates`) | Duplicates would inflate counts |
| 2 | Humidity below 0 or above 100 | **Reject** to the rejected folder | Physically impossible |
| 3 | Rain below 0 | **Reject** | Physically impossible |
| 4 | Temperature is `NA` | **Keep the row**, set temperature to null | The rest of the row is still useful |
| 5 | City is empty or spaces only | **Keep the row**, set city to null | Same reason |

Duplicates are removed **before** the reject check, so a duplicated bad row is only counted once.

Rejected rows keep their original values and get a `reject_reason` column (`humidity_out_of_range`, `negative_rain`, or both), so a person can see why each row was dropped.

---

## 8. Pipeline stages in detail

### 8.1 `wait_for_raw` (S3KeySensor)
Waits until `r1/raw/dt=<date>/weather.csv` exists. Checks every 30 seconds, gives up after 5 minutes. Uses `reschedule` mode so it does not hold a worker slot while waiting.

### 8.2 `crawl_raw` (GlueCrawlerOperator)
Runs `r1_raw_crawler`. It finds the new `dt=` folder and adds it as a partition of table `r1_db.raw`. `wait_for_completion=True` means the task ends only when the crawler is back to READY.

### 8.3 `clean_job` (GlueJobOperator)
Runs Glue job `r1_clean` with `--dt <date>`, on **2 workers of type G.1X** (the cost cap).
Inside the job:
1. Reads only that date from `r1_db.raw` using a push-down predicate.
2. Removes duplicates, rejects bad rows, fixes city and temperature.
3. Writes curated Parquet and rejected CSV with `mode("overwrite")` into that date's folder.
4. Prints a log line like `[r1_clean] dt=2026-12-09 in=23 curated=16 rejected=4`.

### 8.4 `crawl_curated` (GlueCrawlerOperator)
Runs `r1_curated_crawler` to register the new curated partition in `r1_db.curated`.

### 8.5 `dq_check` (Glue Data Quality)
Evaluates ruleset `r1_weather_dq` on `r1_db.curated`:

```text
Rules = [
    RowCount > 0,
    ColumnValues "humidity" >= 0,
    ColumnValues "humidity" <= 100,
    ColumnValues "rain_mm" >= 0,
    Completeness "city" >= 0.8,
    Completeness "temperature_c" >= 0.8
]
```

`verify_result_status=True` makes the Airflow task **fail** if any rule fails. Completeness rules are relaxed to 80% because nulls in city and temperature are allowed by design.

### 8.6 `athena_verify` (AthenaOperator)
Runs this query for the date being processed:

```sql
SELECT dt, COUNT(*) AS rows_n, COUNT(city) AS city_nonnull, COUNT(temperature_c) AS temp_nonnull
FROM curated WHERE dt = '<date>' GROUP BY dt
```

Expected result: `rows_n = 16`, `city_nonnull = 14`, `temp_nonnull = 14`.

### 8.7 `notify_log` (TaskFlow `@task`)
Reads the Athena result through XCom (the query execution id), fails if no rows came back, and prints a one-line summary in the task log.

### 8.8 `notify_sns` (SnsPublishOperator)
Publishes a success message to an SNS topic, which emails the subscriber.

### Screenshots: the pipeline running

**The DAG as Airflow draws it:** 8 tasks in a straight line, each showing its operator type.

![Airflow graph view of the 8 tasks](docs/images/airflow-dag-graph.png)

**S3 layout:** everything lives under one `r1/` prefix, split by purpose (raw input, curated output, rejected rows, the Glue script, Athena results).

![S3 bucket r1 prefix with five folders](docs/images/s3-r1-layout.png)

**Athena proof:** one query over the whole `curated` table, grouped by date. Every date has 16 rows, 14 with a city and 14 with a temperature, and the query scanned only 0.84 KB (partitioned Parquet).

![Athena result: 3 dates, 16 / 14 / 14 each](docs/images/athena-result.png)

**Glue Data Quality:** latest run of ruleset `r1_weather_dq` on the curated table: DQ score 100%, 6 of 6 rules passed. The trend on the right shows the score stayed at 100% across the last runs.

![Glue Data Quality result: 6 of 6 rules passed](docs/images/glue-dq-result.png)

**Glue job `r1_clean`:** every run Succeeded with Glue 6.0, worker type G.1X and 2 workers (the cost cap). The run details on the bottom show the capacity and execution time.

![Glue job runs, all succeeded, G.1X, 2 workers](docs/images/glue-job-runs.png)

**Airflow: a successful DAG run.** All 8 tasks are green, run parameter `dt: 2026-12-08`. This run was a **rerun** of an already processed date, and it produced the same 16 curated rows (idempotency). The red squares in the grid on the left are older runs that failed earlier while I was fixing permissions; they are kept as an honest history.

![Airflow DAG run with all 8 tasks successful](docs/images/airflow-dag-run-success.png)

**SNS email:** the final task `notify_sns` delivered this message to the subscriber's inbox.

![SNS success email for dt=2026-12-08](docs/images/sns-success-email.png)

**Backfill:** one Backfill (2026-12-08 to 2026-12-10) created 3 DAG runs, one per date, all Success.

![Airflow Backfill #1 with 3 successful runs](docs/images/airflow-backfill-success.png)

---

## 9. AWS resources

Everything created for this project uses the `r1` prefix, so it never mixes with other work.

| Type | Name |
|------|------|
| Region | `ap-southeast-2` |
| S3 bucket | `r1-weather-5914-apse2` (prefix `r1/`) |
| S3 layout | `r1/raw/`, `r1/curated/`, `r1/rejected/`, `r1/scripts/`, `r1/athena-results/` |
| Glue database | `r1_db` (tables `raw`, `curated`) |
| Crawlers | `r1_raw_crawler`, `r1_curated_crawler` |
| Glue job | `r1_clean` (Glue 6.0, G.1X, 2 workers) |
| DQ ruleset | `r1_weather_dq` |
| IAM role (for Glue) | `r1_glue_role` |
| IAM user (for Airflow) | `r1_airflow_user` with policy `r1-airflow-policy` |
| SNS topic | `r1-weather-alerts` |
| Airflow DAG | `r1_weather_pipeline` |

---

## 10. Security and IAM

- **Secrets live only in `.env`**, which is git-ignored. The AWS secret key must never be pasted in chat, issues, screenshots or committed files.
- The DAG uses `aws_conn_id=None`, so boto3 reads credentials from the container's environment variables (loaded from `.env`). No keys are stored in Airflow.
- **Two separate permission sets (do not mix them up):**
  - *User policy* on the Airflow user: what Airflow itself may call (start crawlers and jobs, run Athena, publish to the SNS topic, read the bucket prefix).
  - *Role policy* on the Glue role: what the Glue job and DQ run may touch (the `r1/` S3 prefix, the `r1_db` database, the DQ ruleset, CloudWatch logs).
- **Least privilege:** every statement is limited to `r1_*` resources. `iam:PassRole` is allowed only for `r1_glue_role` and only to the Glue service.
- A few actions (for example `glue:GetCrawlerMetrics`) do not support resource-level limits and need `"Resource": "*"`.
- IAM changes can take 1 to 2 minutes to apply. Test with a free CLI call before starting a paid run.

---

## 11. Build it yourself, step by step

Each step is small and ends with a check, so you know it worked before moving on.

### Step 0: Tools and region
1. Install Docker Desktop and the Astro CLI and the AWS CLI.
2. Configure credentials for a dedicated IAM user.
3. Check the identity and region:
   ```bash
   aws sts get-caller-identity
   aws configure get region        # expect ap-southeast-2
   ```

### Step 1: Create the Astro project
1. In an empty folder run `astro dev init`.
2. Add `apache-airflow-providers-amazon` to `requirements.txt`.
3. Create `.env` with your AWS keys and region (use your own values, never paste real keys in chat or commit them). Confirm `.env` is in `.gitignore`.
   ```text
   AWS_ACCESS_KEY_ID=<your access key id>
   AWS_SECRET_ACCESS_KEY=<your secret key>
   AWS_DEFAULT_REGION=ap-southeast-2
   ```
4. Start Airflow: `astro dev start` (UI at `http://localhost:8080`).
5. After any change to `requirements.txt` run `astro dev restart`.

### Step 2: Generate data and upload to S3
1. Create the bucket (once) in `ap-southeast-2`.
2. Generate files:
   ```bash
   python3 include/generate_weather.py 2026-12-08
   python3 include/generate_weather.py 2026-12-09
   python3 include/generate_weather.py 2026-12-10
   ```
3. Upload each date into its own partition folder:
   ```bash
   aws s3 cp data/raw/dt=2026-12-08/weather.csv s3://<bucket>/r1/raw/dt=2026-12-08/weather.csv
   ```
4. Check: `aws s3 ls s3://<bucket>/r1/raw/ --recursive`

### Step 3: Raw crawler
1. Create Glue database `r1_db`.
2. Create crawler `r1_raw_crawler` pointing at `s3://<bucket>/r1/raw/` with target database `r1_db`.
3. Run it: `aws glue start-crawler --name r1_raw_crawler`
4. Check: table `r1_db.raw` exists, has the 5 columns plus a `dt` partition column.

### Step 4: Glue cleaning job
1. Upload the script: `aws s3 cp include/r1_clean.py s3://<bucket>/r1/scripts/r1_clean.py`
2. Create job `r1_clean`: Glue 6.0, `G.1X`, **2 workers**, role `r1_glue_role`, script location above, default argument `--dt 2026-12-08`.
3. Run it once by hand:
   ```bash
   aws glue start-job-run --job-name r1_clean --arguments '{"--dt":"2026-12-08"}'
   ```
4. Check: one Parquet file in `r1/curated/dt=2026-12-08/`, one CSV in `r1/rejected/dt=2026-12-08/`, log line shows `in=23 curated=16 rejected=4`.

### Step 5: Curated crawler and Data Quality
1. Create `r1_curated_crawler` for `s3://<bucket>/r1/curated/`. Run it. Table `r1_db.curated` appears.
2. Save `include/r1_weather_dq.dqdl` as ruleset `r1_weather_dq` on `r1_db.curated`.
3. Run an evaluation once by hand. Check: all 6 rules PASS.

### Step 6: Verify with Athena
1. In the Athena console pick database `r1_db` and set the query result location to `s3://<bucket>/r1/athena-results/`.
2. Run the query from [8.6](#86-athena_verify-athenaoperator).
3. Check: 16 / 14 / 14.

### Step 7: Build the DAG one task at a time
Add one task, run the DAG, make it green, then add the next. Order used here:
1. `wait_for_raw`
2. `crawl_raw`
3. `clean_job`
4. `crawl_curated`
5. `dq_check`
6. `athena_verify`
7. `notify_log`
8. `notify_sns` (create the topic and confirm the email subscription first)

Trigger from the UI and put the date in **Run Parameters, field `dt`**.

### Step 8: Rerun and backfill
See [section 12](#12-rerun-idempotency-and-backfill).

---

## 12. Rerun, idempotency and backfill

**Idempotent** means running the same thing again gives the same result (like pressing a lift button twice).

- The Glue job writes with `mode("overwrite")` to the folder of **one date**. A rerun replaces that folder completely. It is not an append and not a row-level update, so rows never double. This is why curated stays at 16 rows, not 32.
- Crawlers only update metadata. Rerunning them adds missing partitions and never creates a duplicate table.
- A run for `2026-12-09` never reads or writes the `dt=2026-12-08` folders.
- The DAG picks its date with `{{ params.dt or ds }}`: the `dt` field if someone typed it in a manual trigger, otherwise the run's logical date `ds`.

**Overwrite vs upsert:** this pipeline *overwrites* a whole partition folder. An *upsert* would update matching rows by a key and insert new ones. Overwrite also removes rows that disappeared from the source, which suits daily snapshot files like this one.

**Verified:** dates `2026-12-08`, `09` and `10` each produced 16 curated rows, one Parquet and one CSV per date, and `r1_db.curated` shows exactly one partition per date (3 in total), even after the backfill rewrote all three.

**Backfill** means processing past dates in bulk. Implemented design:
- `schedule="@daily"` and `{{ params.dt or ds }}`, so each DAG run maps to one date.
- `start_date=2026-12-08` (first date with data) and `catchup=False`, so no useless runs are created for dates without data. Past dates are processed on demand with the Airflow Backfill form.
- `max_active_runs=1`, so backfilled dates run one after another and Glue cost stays low.
- `retries=2` for transient network errors, but `retries=0` on `wait_for_raw` (a missing file will not appear by retrying) and on `dq_check` (a failed rule is a data problem, and each retry costs money).
- `dt` is declared as `Param(None, type=["null", "string"])`, so the Backfill form does not demand a value.
- `{{ ds }}` is in UTC. A manual run late at night in IST can show the previous date, so type `dt` explicitly for manual runs.

**Backfill #1 (2026-12-08 to 2026-12-10):** 3 runs, all Success.

---

## 13. Problems I hit and how I fixed them

| Problem | Cause | Fix |
|---------|-------|-----|
| Glue job failed with `CAST_INVALID_INPUT` for `NA` | Glue 6.0 Spark has **ANSI mode on**, so `cast("double")` raises an error on bad text | Use `F.expr("try_cast(temperature_c AS DOUBLE)")`, which returns null instead |
| DQ run `FAILED` three times (AccessDenied) | The DQ permission block was saved into the wrong policy (user policy instead of role policy) | Put it in the Glue **role** policy. A *failed run* is a tool problem, a *failed rule* is a data problem |
| `crawl_raw` AccessDenied on `glue:GetCrawlerMetrics` | Action needs `"Resource": "*"` | Added a separate statement. Then waited for IAM to apply |
| Airflow: `No module named airflow.providers.amazon` | Provider not installed | Added to `requirements.txt`, then `astro dev restart` |
| Import error for the DQ operator | Wrong module path | The operator lives in `operators/glue.py` |
| Run processed the wrong date | Logical Date was changed but the `dt` parameter was not | Set the `dt` field in Run Parameters (or use the Backfill form, which sets `ds`) |
| Backfill form marked `dt` as required and the button stayed disabled | `Param("", type="string")` does not allow an empty value | `Param(None, type=["null", "string"])` |
| `clean_job` failed with `ConnectionClosedError` | Short network drop between Airflow container and AWS | Clear the task and rerun. Add `retries` |
| SNS `AuthorizationError` right after a policy change | IAM change not applied yet | Wait a minute and retry |

---

## 14. Cost control and cleanup

- Glue jobs and DQ runs use **at most 2 workers (G.1X)**.
- Crawlers are billed only while running.
- Stop Airflow when idle: `astro dev stop`.

**When you are done, delete everything created for this project:**
1. Empty then delete the S3 bucket (including `r1/athena-results/`).
2. Delete both crawlers, the Glue job, the DQ ruleset and database `r1_db`.
3. Delete the SNS topic and its subscriptions.
4. Delete IAM role `r1_glue_role`, the Airflow IAM user (and its access key) and policy `r1-airflow-policy`.
5. Delete any local backup of `.env`.

---

## 15. Key concepts glossary

| Term | Meaning | Example here |
|------|---------|--------------|
| Partition | A folder per value of a column | `dt=2026-12-09` |
| Crawler | Reads files and records schema/partitions in the catalog | `r1_raw_crawler` |
| Data Catalog | Glue's table of contents for data in S3 | database `r1_db` |
| Curated / rejected | Good rows / bad rows kept separately | Parquet / CSV folders |
| Parquet | Compressed columnar file format, fast for analytics | curated output |
| Lazy evaluation | Spark plans work and runs it only at an *action* (`count`, `write`) | `cache()` fills at the first action |
| ANSI mode | Strict SQL behaviour: bad casts raise errors | why `try_cast` is needed |
| DQDL | Data Quality Definition Language | `ColumnValues "humidity" <= 100` |
| Sensor vs operator | Sensor waits for something, operator does something | `S3KeySensor` vs `GlueJobOperator` |
| XCom | Small values passed between tasks | Athena query id |
| Logical date and `ds` | The date a run represents, as text `YYYY-MM-DD` (UTC) | used for scheduled runs and backfill |
| Idempotency | Rerun gives the same result | partition overwrite |

---

## 16. Design decisions and why

| Decision | Why |
|----------|-----|
| Folder per date (`dt=YYYY-MM-DD`) | Each run reads and writes only its own date, which makes rerun and backfill safe and keeps Athena queries cheap |
| Overwrite per partition, not upsert | Source is a full daily snapshot with no reliable row key, so replacing the whole date folder is simplest and removes stale rows |
| Parquet for curated, CSV for rejected | Parquet is compact and fast for analytics. Rejected rows are for people to read, so a plain CSV with a `reject_reason` is easier |
| Reject bad numbers, null out small problems | Impossible values (humidity 130, rain -5) cannot be trusted, so the row is dropped. `NA` temperature or empty city still leaves a useful row, so only that field becomes null |
| Dedupe before the reject check | A duplicated bad row is then counted once |
| `try_cast` instead of `cast` | Glue 6.0 runs Spark with ANSI mode, where a bad cast raises an error |
| Crawlers instead of hard-coded tables | New date folders become new partitions automatically |
| Data Quality after the job, with `verify_result_status=True` | A failed rule stops the pipeline before the success email |
| Separate user policy and role policy | Airflow's identity and the Glue job's identity need different, minimal permissions |
| `max_active_runs=1` and 2 workers | Keeps Glue cost low during backfill |
| `retries=0` on sensor and DQ check | A missing file or a failed rule will not be fixed by retrying |

---

## 17. Interview questions this project can answer

**Explain the pipeline in a few lines.**
Airflow orchestrates: it waits for the raw file, runs a crawler so the catalog knows the new partition, starts a Glue Spark job that cleans the data into curated Parquet and rejected CSV, runs a second crawler, runs Glue Data Quality, verifies with an Athena query, then logs a summary and emails through SNS. Airflow decides order and timing, Glue does the data work, the catalog remembers schema and partitions.

**Why does a rerun not duplicate data? (idempotency)**
The job overwrites one date folder completely, so the output depends only on the input for that date. Crawlers only update metadata, and the partition key `dt` already exists, so no second partition appears.

**What do you check when the Glue job fails?**
Airflow task log for the run id, then Glue and CloudWatch logs for the real error. Classify it: permission (check the role policy and the user policy), data or code (for example the ANSI cast error), or a transient network error (clear and retry). Fix the cause first, look at that date's S3 folder (an overwrite can leave it partial), then rerun.

**Crawler vs Glue job?**
A crawler only records schema and partitions in the catalog. The Glue job is the only step that changes data.

**Overwrite vs upsert?**
Overwrite replaces a whole partition and suits snapshot data. Upsert updates rows by key and suits changing records with a reliable key, usually with Delta, Iceberg or Hudi.

**Logical date vs `dt` here?**
A scheduled run or backfill uses the logical date (`ds`, in UTC). A manual run can override it with the `dt` parameter.

**Run count vs partition count?**
A backfill from 12-01 with catchup would create 10 runs, but only dates that have raw data finish and create partitions. Failed runs create none.

---

## 18. Status and next steps

- [x] Steps 0 to 7 complete and green end to end
- [x] Rerun and idempotency verified in S3
- [x] Second date (`2026-12-09`) processed
- [x] Third date (`2026-12-10`), 3 partitions in `r1_db.curated`
- [x] `@daily` schedule with `{{ ds }}` and `retries`, then a real backfill (3 runs, all Success)
- [ ] Cleanup of AWS resources when finished
