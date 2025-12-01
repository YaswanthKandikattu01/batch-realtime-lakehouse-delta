# Databricks PySpark script: streaming ingest into Delta bronze table.
# This would typically be attached to a Databricks job with a cluster that
# has the Delta Lake runtime enabled.

from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType, IntegerType

spark = (
    SparkSession.builder.appName("BronzeStreamIngest")
    .getOrCreate()
)

spark.conf.set("spark.sql.shuffle.partitions", "1")

# Configure your S3 base path or use DBFS mounts if set up.
# For example: s3://your-bucket/lakehouse/bronze/orders
bronze_path = "s3://your-bucket/lakehouse/bronze/orders"

# Example schema for streaming events
event_schema = StructType(
    [
        StructField("order_id", StringType()),
        StructField("customer_id", StringType()),
        StructField("order_ts", TimestampType()),
        StructField("country", StringType()),
        StructField("product_id", StringType()),
        StructField("product_name", StringType()),
        StructField("category", StringType()),
        StructField("unit_price", DoubleType()),
        StructField("quantity", IntegerType()),
    ]
)

# Example streaming source:
# - In a real setup, you might use Kafka, Auto Loader, or Kinesis.
# - Here we show file-based streaming from S3 path "raw_stream".
raw_stream_path = "s3://your-bucket/lakehouse/raw_stream/orders"

df_stream = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .schema(event_schema)
    .load(raw_stream_path)
)

# Write to Delta bronze table as an append-only stream
(
    df_stream.writeStream.format("delta")
    .outputMode("append")
    .option("checkpointLocation", bronze_path + "_checkpoint")
    .start(bronze_path)
    .awaitTermination()
)
