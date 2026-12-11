# REFERENCE: Nitin ka Data Engineering Mind Map

## 1. Goal
Airflow 3 (Astro) + AWS Glue 6.0 ka poora pipeline 5 baar scratch se banana, har cheez samajhna aur interviewer ko samjha sakna.
Round 1 = weather data. Round 2 se 5 = naya dataset, break-and-fix, aakhir mein 2 ghante ka timed rehearsal bina AI ke.
Teacher style: pehle kya aur kyun, phir code. Har step ke baad Nitin se poochho: isne kya kiya, rerun par kya hoga, ye kab tutega.

## 2. Pipeline ka mind map
S3 raw (bronze, dt= partition)
  -> S3 sensor (deferrable)
  -> Raw crawler -> Data Catalog table
  -> Glue job (clean): valid rows -> curated Parquet (silver), gandi rows -> rejected CSV (quarantine)
  -> Daily summary (gold)
  -> Curated crawler
  -> Glue Data Quality (DQDL ruleset)
  -> Athena query (verify)
  -> Notification (SNS, baad mein)
Airflow sirf orchestrate karta hai (kab, kya, kis order mein). Glue asli kaam karta hai. Catalog yaad rakhta hai. DQ jaanchta hai.

## 3. Airflow concepts (yaad rakhne ke liye)
- Parts: scheduler, DAG processor, API server, triggerer, executor, worker.
- Waiting: sensor ke 3 mode: poke, reschedule, deferrable (sabse sasta).
- Control: queue (Celery), pool, max_active_runs, trigger rule (all_success, all_done, one_failed).
- Data-driven: Asset, TriggerDagRunOperator.
- Time: logical date / `ds`, catchup, backfill, CronTriggerTimetable.
- Data flow: XCom, dynamic task mapping.
- Safety: retries, execution_timeout, callbacks, idempotency (upsert / partition overwrite).
- Extend: provider (Amazon), hook vs operator, connection, secrets backend, plugin, `airflow.sdk`.
- Operators (Amazon provider): `GlueCrawlerRunOperator(task_id, crawler_name)`, `GlueJobOperator(task_id, job_name, ...)`, `GlueDataQualityRuleSetEvaluationRunOperator(task_id, datasource, role, rule_set_names)`.
- NOT VERIFIED: `script_args`, `wait_for_completion`, `deferrable` ke exact params. Docs dekhe bina use mat karo.

## 4. Glue concepts
- Data Catalog, crawler, partition, pushdown predicate, MSCK / partition projection.
- DynamicFrame vs DataFrame, resolveChoice, `try_cast` (ANSI mode mein zaroori).
- Job bookmark vs date-partition rerun, `purge_s3_path`, `job.commit()`.
- DPU (~$0.308 per DPU-hour, 1 min minimum), worker G.1X = 1 DPU. Practice mein 2 workers se zyada nahi.
- Formats: Parquet (default), Iceberg, Delta. DELTA_EMPTY_DATA = write mein zero columns.
- DQDL example: `Rules = [ IsComplete "order_id", IsUnique "order_id", ColumnValues "amount" > 0 ]`.

## 5. Architecture concepts
- Ingestion: pull/push, full vs incremental, CDC.
- Medallion: bronze (kaccha), silver (saaf), gold (summary), quarantine (rejected).
- Batch vs streaming; queue vs stream vs pub-sub; lambda vs kappa; lakehouse; ETL vs ELT; data mesh; warehouse vs lake.
- Warehouses: BigQuery, Snowflake, Redshift. Athena = S3 par SQL, scan ke hisaab se paisa.
- Big Data 3 Vs: Volume, Velocity, Variety.

## 6. Audio / notes ka index (Downloads mein)
Notes files (NotebookLM sources): `DE Notes 01` se `06` aur `Nitin Data Engineering Interview Revision.md`.
(Har note ki `_1.md` copy duplicate hai, ignore karo.)
- A00 Master Overview: poora guide, bada picture.
- A01 Airflow Queues Triggers: Notes 01.
- A02 Providers Hooks Plugins: Notes 02.
- A03 Glue Catalog DQDL: Notes 03.
- A04 Architecture Medallion Streaming: Notes 04.
- A05 Full Pipeline: Notes 05.
- A06 Interview QA Production: Notes 06.
- B01 Dollar Mistakes, B02 Airflow Glue Architecture, B03 Airflow Glue Interview Notes: purani audios.
Jab Nitin kisi topic mein atke, bolo ki kaun si audio dobara sune (jaise "Glue ka catalog confuse hai to A03").

## 7. Round 1 ke naam (sab naye, purane se alag)
- Folder: `~/de-round-1`
- S3: bucket `glue-practice-1194128442`, prefix `r1/` (purana `nitin/` mat chhuo)
- Glue: database `r1_db`, crawlers `r1_raw_crawler` / `r1_curated_crawler`, job `r1_clean`, DQ `r1_weather_dq`
- Airflow DAG: `r1_weather_pipeline`
- Region: ap-southeast-2
- IAM: user `r1-airflow` (policy `r1-airflow-policy`, sirf Glue/Athena/S3 r1+athena-results/PassRole). Role `AWSGlueServiceRole-practice` reuse hoga. Access key abhi nahi bani, Step 7 mein banegi, kabhi chat ya git mein mat daalna.
- Purana user `nitin-airflow-dev` nahi chhuna.

## 8. Account ki sthiti (Nitin ke batane ke hisaab se)
Ho chuka: database `exam_nitin` drop, bucket `nitin-bucket1995` delete, Anna IAM user delete, `r1-airflow` user aur policy ban gayi.
Baaki (confirm karna hai): Glue jobs (`orders_clean_nitin`, `Practicewith_anshlamha`), 3 crawlers, DQ ruleset `orders_curated_dq_nitin`, Lambda `triggerlambda`, `glue-practice` bucket ke andar `nitin/` aur `athena-results/` ka content, database `glue_orders`, Budget alert ($5, 80%).
Rakhna hai: bucket `glue-practice-1194128442`, `aws-glue-assets-...` bucket, `default` database, role `AWSGlueServiceRole-practice`.

## 9. Safety rules
- Koi AWS resource banane ya delete karne se pehle Nitin se poochho.
- Secrets (keys, passwords) kabhi chat, `.env` commit ya git mein nahi.
- Round khatam hote hi saare `r1` resources delete karne ki list do.
- CLI/Airflow user ko `iam:Create*` kabhi mat do, sirf `PassRole`.