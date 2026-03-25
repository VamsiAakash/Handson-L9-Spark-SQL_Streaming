from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, sum as spark_sum, avg
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType
import os

spark = SparkSession.builder \
    .appName("RideSharingAnalytics-Task2") \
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

aggregated_df = parsed_df \
    .groupBy("driver_id") \
    .agg(
        spark_sum("fare_amount").alias("total_fare"),
        avg("distance_km").alias("avg_distance")
    )

output_dir = "outputs/task_2"
os.makedirs(output_dir, exist_ok=True)

def write_batch_to_csv(batch_df, batch_id):
    if batch_df.count() == 0:
        print(f"Batch {batch_id} is empty, skipping.")
        return
    output_path = os.path.join(output_dir, f"batch_{batch_id}")
    batch_df.coalesce(1) \
        .write \
        .option("header", True) \
        .mode("overwrite") \
        .csv(output_path)
    print(f"Batch {batch_id} written to {output_path}")

query = aggregated_df.writeStream \
    .outputMode("complete") \
    .foreachBatch(write_batch_to_csv) \
    .start()

query.awaitTermination()