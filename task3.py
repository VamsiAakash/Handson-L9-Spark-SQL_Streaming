from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, sum as spark_sum, to_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType
import os

spark = SparkSession.builder \
    .appName("RideSharingAnalytics-Task3") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("trip_id",      StringType(),  True),
    StructField("driver_id",    IntegerType(), True),
    StructField("distance_km",  DoubleType(),  True),
    StructField("fare_amount",  DoubleType(),  True),
    StructField("timestamp",    StringType(),  True)
])

raw_stream = spark.readStream \
    .format("socket") \
    .option("host", "localhost") \
    .option("port", 9999) \
    .load()

parsed_df = raw_stream \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*")

with_event_time = parsed_df.withColumn(
    "event_time",
    to_timestamp(col("timestamp"), "yyyy-MM-dd HH:mm:ss")
)

windowed_df = with_event_time \
    .withWatermark("event_time", "1 minute") \
    .groupBy(
        window(col("event_time"), "5 minutes", "1 minute")
    ) \
    .agg(spark_sum("fare_amount").alias("total_fare"))

result_df = windowed_df \
    .withColumn("window_start", col("window.start")) \
    .withColumn("window_end",   col("window.end")) \
    .drop("window")

output_dir = "outputs/task_3"
os.makedirs(output_dir, exist_ok=True)

def write_batch_to_csv(batch_df, batch_id):
    output_path = os.path.join(output_dir, f"batch_{batch_id}")
    batch_df.coalesce(1) \
        .write \
        .option("header", True) \
        .mode("overwrite") \
        .csv(output_path)
    print(f"Batch {batch_id} written to {output_path}")

query = result_df.writeStream \
    .outputMode("append") \
    .foreachBatch(write_batch_to_csv) \
    .start()

query.awaitTermination()