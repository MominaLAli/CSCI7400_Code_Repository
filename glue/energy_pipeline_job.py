import sys
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql.functions import *
from pyspark.sql.window import Window

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

BUCKET = "s3://energy-load-forecasting-mtsu"

df = spark.read.option("header","true")\
    .option("inferSchema","true")\
    .csv(f"{BUCKET}/raw/pjm_4year/pjm_4year.csv")

df = df.filter(col("type") == "D")
df = df.withColumn("period", to_timestamp(col("period"), "yyyy-MM-dd'T'HH"))
df = df.dropna(subset=["period","value"])

df = df.withColumn("hour", hour("period"))\
       .withColumn("day_of_week", dayofweek("period"))\
       .withColumn("month", month("period"))\
       .withColumn("year", year("period"))\
       .withColumn("is_weekend", (dayofweek("period").isin([1,7])).cast("int"))

w = Window.orderBy("period")
df = df.withColumn("lag_1h", lag("value",1).over(w))\
       .withColumn("lag_24h", lag("value",24).over(w))\
       .withColumn("lag_168h", lag("value",168).over(w))

w24 = Window.orderBy("period").rowsBetween(-23,0)
df = df.withColumn("rolling_avg_24h", avg("value").over(w24))

p95 = df.approxQuantile("value", [0.95], 0.01)[0]
df = df.withColumn("is_peak", (col("value") > p95).cast("int"))

df.write.mode("overwrite")\
    .option("header","true")\
    .csv(f"{BUCKET}/features/pjm_features")

summary = df.groupBy("year","month")\
    .agg(
        avg("value").alias("avg_demand"),
        max("value").alias("peak_demand"),
        min("value").alias("min_demand"),
        sum("is_peak").alias("peak_hours_count")
    ).orderBy("year","month")

summary.write.mode("overwrite")\
    .option("header","true")\
    .csv(f"{BUCKET}/outputs/monthly_summary")

job.commit()
