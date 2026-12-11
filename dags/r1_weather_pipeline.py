from datetime import datetime, timedelta

from airflow.sdk import DAG, Param, task
from airflow.providers.amazon.aws.hooks.athena import AthenaHook
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.providers.amazon.aws.operators.glue_crawler import GlueCrawlerOperator
from airflow.providers.amazon.aws.operators.athena import AthenaOperator
from airflow.providers.amazon.aws.operators.sns import SnsPublishOperator
from airflow.providers.amazon.aws.operators.glue import (
    GlueJobOperator,
    GlueDataQualityRuleSetEvaluationRunOperator,  # DQ operator bhi isi glue.py module mein hai
)

BUCKET = "r1-weather-5914-apse2"
REGION = "ap-southeast-2"

# Kaun si date process karni hai:
#  - agar trigger form mein dt likha hai to wahi (manual run)
#  - nahi likha (khali) to run ki logical date {{ ds }} (scheduled run / Backfill)
# NOTE: {{ ds }} UTC mein hoti hai (IST se ~5.5 ghante peeche)
DT = "{{ params.dt or ds }}"

with DAG(
    dag_id="r1_weather_pipeline",          # DAG ka naam (Airflow UI mein yahi dikhega)
    start_date=datetime(2026, 12, 8),      # pehli date jiska raw data hai (isse pehle ke runs nahi bante)
    schedule="@daily",                     # roz ek run, har run = ek date
    catchup=False,                         # purani dates ke runs apne aap nahi chalenge (Backfill button se chalao)
    max_active_runs=1,                     # ek samay mein ek hi date, taaki Glue ka kharcha na badhe
    default_args={
        "retries": 2,                          # network jaise chhote error par 2 baar dobara try
        "retry_delay": timedelta(minutes=1),   # har try ke beech 1 minute ruko
    },
    # None (khali) allowed: Backfill form mein dt zaroori nahi rahega. Khali = {{ ds }} use hoga
    params={"dt": Param(None, type=["null", "string"])},
    tags=["r1"],
) as dag:

    # Task 1: S3 mein raw file aane tak intezaar karo
    wait_for_raw = S3KeySensor(
        task_id="wait_for_raw",
        bucket_name=BUCKET,
        bucket_key=f"r1/raw/dt={DT}/weather.csv",  # DT = {{ }} template, run ke time bharta hai
        aws_conn_id=None,        # connection nahi, seedha .env ke AWS keys (container ke env vars) use karo
        poke_interval=30,        # har 30 second mein S3 check karo
        timeout=300,             # 5 minute mein file na mile to fail kar do
        mode="reschedule",       # intezaar ke beech worker slot khali chhodo
        retries=0,               # file hai hi nahi to retry se kuch nahi badlega (15 minute bekaar jate)
    )

    # Task 2: raw crawler chalao taaki naya dt= partition table (r1_db.raw) mein jud jaye
    crawl_raw = GlueCrawlerOperator(
        task_id="crawl_raw",
        config={"Name": "r1_raw_crawler"},  # kaun sa crawler chalana hai
        aws_conn_id=None,                   # .env ke keys use karo
        region_name=REGION,
        wait_for_completion=True,           # crawler READY hone tak task khatam nahi hoga
    )

    # Task 3: Glue job r1_clean chalao (raw -> curated Parquet + rejected CSV)
    clean_job = GlueJobOperator(
        task_id="clean_job",
        job_name="r1_clean",
        script_args={"--dt": DT},                                    # job ko date bhejo
        run_job_kwargs={"WorkerType": "G.1X", "NumberOfWorkers": 2},  # cost limit: max 2 workers
        wait_for_completion=True,                                    # job khatam hone tak ruko
        aws_conn_id=None,
        region_name=REGION,
    )

    # Task 4: curated crawler chalao taaki naya dt= partition r1_db.curated mein jud jaye
    crawl_curated = GlueCrawlerOperator(
        task_id="crawl_curated",
        config={"Name": "r1_curated_crawler"},
        aws_conn_id=None,
        region_name=REGION,
        wait_for_completion=True,   # crawler READY hone tak ruko
    )

    # Task 5: Data Quality check, curated table par r1_weather_dq ke rules chalao
    dq_check = GlueDataQualityRuleSetEvaluationRunOperator(
        task_id="dq_check",
        datasource={"GlueTable": {"DatabaseName": "r1_db", "TableName": "curated"}},
        role="r1_glue_role",
        rule_set_names=["r1_weather_dq"],
        number_of_workers=2,          # cost limit: 2 workers
        timeout=10,                   # 10 minute se zyada nahi chalega
        verify_result_status=True,    # koi bhi rule FAIL ho to task fail kar do
        retries=0,                    # rule FAIL data ki dikkat hai, retry se theek nahi hogi (aur paise lagte)
        wait_for_completion=True,
        aws_conn_id=None,
        region_name=REGION,
    )

    # Task 6: Athena query, is dt ki curated rows gino (data sach mein table mein pahuncha ya nahi)
    athena_verify = AthenaOperator(
        task_id="athena_verify",
        query=(
            "SELECT dt, COUNT(*) AS rows_n, COUNT(city) AS city_nonnull, "
            "COUNT(temperature_c) AS temp_nonnull "
            f"FROM curated WHERE dt = '{DT}' GROUP BY dt"
        ),
        database="r1_db",
        output_location=f"s3://{BUCKET}/r1/athena-results/",  # Athena apna result yahan likhta hai
        workgroup="primary",
        aws_conn_id=None,
        region_name=REGION,
    )

    # Task 7a: simple notification, Athena ka result padho aur Airflow log mein summary likho
    @task(task_id="notify_log")
    def notify_log(query_execution_id: str, dt: str):
        hook = AthenaHook(aws_conn_id=None, region_name=REGION)
        rows = hook.get_query_results(query_execution_id)["ResultSet"]["Rows"]
        # rows[0] = header (dt, rows_n, ...), rows[1] = asli data
        if len(rows) < 2:
            raise ValueError(f"dt={dt}: curated table mein koi row nahi mili")
        vals = [c.get("VarCharValue") for c in rows[1]["Data"]]
        print(f"[r1 notify] dt={vals[0]} rows={vals[1]} city_nonnull={vals[2]} temp_nonnull={vals[3]} | DQ passed")

    # athena_verify.output = us task ka return value (query_execution_id)
    notify = notify_log(athena_verify.output, DT)

    # Task 7b: SNS email, pipeline poori hone par asli email bhejo
    notify_sns = SnsPublishOperator(
        task_id="notify_sns",
        target_arn=f"arn:aws:sns:{REGION}:356689065914:r1-weather-alerts",
        subject=f"r1 weather pipeline: SUCCESS dt={DT}",
        message=(
            f"r1_weather_pipeline poora hua. dt={DT}. "
            "DQ rules passed, curated data Athena se verify hua."
        ),
        aws_conn_id=None,
        region_name=REGION,
    )

    # Order: file ka intezaar -> raw crawler -> Glue job -> curated crawler -> DQ -> Athena -> notify (log + email)
    wait_for_raw >> crawl_raw >> clean_job >> crawl_curated >> dq_check >> athena_verify >> notify >> notify_sns
