import sys
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from pyspark.context import SparkContext
from pyspark.sql import functions as F

# ---- Job ke arguments: kaun si date saaf karni hai (jaise --dt 2026-12-08) ----
args = getResolvedOptions(sys.argv, ["JOB_NAME", "dt"])
DT = args["dt"]

BUCKET = "r1-weather-5914-apse2"
CURATED_PATH = f"s3://{BUCKET}/r1/curated/dt={DT}/"
REJECTED_PATH = f"s3://{BUCKET}/r1/rejected/dt={DT}/"

# ---- Spark / Glue ka setup (har Glue script mein ye boilerplate hota hai) ----
sc = SparkContext.getOrCreate()
glue_context = GlueContext(sc)
spark = glue_context.spark_session

# ---- 1. Raw table padho, sirf ek date ka partition (push_down_predicate = sirf wahi folder padho) ----
raw_dyf = glue_context.create_dynamic_frame.from_catalog(
    database="r1_db",
    table_name="raw",
    push_down_predicate=f"dt='{DT}'",
)
df = raw_dyf.toDF().drop("dt")  # dt ab folder ke naam mein jayega, column mein nahi chahiye

total_in = df.count()

# ---- 2. Pehle duplicates hatao (poori same row ki sirf 1 copy) ----
df = df.dropDuplicates()

# ---- 3. Reject ka rule: humidity 0-100 ke bahar YA rain_mm negative ----
# coalesce(..., False): agar value null ho to condition null aati hai, usse "reject nahi" maano
bad_humidity = F.coalesce((F.col("humidity") < 0) | (F.col("humidity") > 100), F.lit(False))
bad_rain = F.coalesce(F.col("rain_mm") < 0, F.lit(False))

# Reject karne ki wajah bhi likh do taaki baad mein samajh aaye
reason = (
    F.when(bad_humidity & bad_rain, F.lit("humidity_out_of_range,negative_rain"))
    .when(bad_humidity, F.lit("humidity_out_of_range"))
    .when(bad_rain, F.lit("negative_rain"))
)

flagged = df.withColumn("reject_reason", reason)
rejected = flagged.filter(F.col("reject_reason").isNotNull())  # asli (raw) values ke saath
good = flagged.filter(F.col("reject_reason").isNull()).drop("reject_reason")

# ---- 4. Saaf rows ki safai ----
curated = (
    good
    # Glue 6.0 mein ANSI mode on hai: normal cast "NA" par error deta hai.
    # try_cast kharab value (jaise "NA") par error ki jagah null deta hai
    .withColumn("temperature_c", F.expr("try_cast(temperature_c AS DOUBLE)"))
    # city khali ya sirf space ho to null banao
    .withColumn(
        "city",
        F.when(F.trim(F.col("city")) == "", F.lit(None)).otherwise(F.trim(F.col("city"))),
    )
)

# cache() = result memory mein rakh lo, taaki neeche count() dobara poora kaam na kare
curated = curated.cache()
rejected = rejected.cache()

# ---- 5. S3 mein likho. mode("overwrite") = rerun par isi date ka folder badla jayega, duplicate nahi banega ----
curated.coalesce(1).write.mode("overwrite").parquet(CURATED_PATH)
rejected.coalesce(1).write.mode("overwrite").option("header", True).csv(REJECTED_PATH)

# ---- Log: CloudWatch mein dikhega (kitni row aayi, kitni gayi) ----
print(f"[r1_clean] dt={DT} in={total_in} curated={curated.count()} rejected={rejected.count()}")
