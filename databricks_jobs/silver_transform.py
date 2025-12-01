# Databricks PySpark script: batch transform from bronze to silver Delta table.

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim

spark = (
    SparkSession.builder.appName("SilverTransform")
    .getOrCreate()
)

spark.conf.set("spark.sql.shuffle.partitions", "1")

bronze_path = "s3://your-bucket/lakehouse/bronze/orders"
silver_path = "s3://your-bucket/lakehouse/silver/orders"

# Read from bronze Delta
df_bronze = spark.read.format("delta").load(bronze_path)

# Basic cleaning:
# - drop null order_id or customer_id
# - trim string columns
# - filter out non-positive quantities or prices
df_silver = (
    df_bronze.dropna(subset=["order_id", "customer_id", "product_id"])
    .withColumn("country", trim(col("country")))
    .withColumn("product_name", trim(col("product_name")))
    .withColumn("category", trim(col("category")))
    .filter(col("quantity") > 0)
    .filter(col("unit_price") > 0)
)

# Upsert into silver Delta table (merge)
from delta.tables import DeltaTable

try:
    silver_delta = DeltaTable.forPath(spark, silver_path)

    (
        silver_delta.alias("t")
        .merge(
            df_silver.alias("s"),
            "t.order_id = s.order_id AND t.product_id = s.product_id",
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
except Exception:
    # If table does not exist yet, just write it the first time
    (
        df_silver.write.format("delta")
        .mode("overwrite")
        .save(silver_path)
    )
