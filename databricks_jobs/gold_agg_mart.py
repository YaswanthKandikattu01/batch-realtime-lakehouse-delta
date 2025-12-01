# Databricks PySpark script: aggregate silver Delta into gold tables (marts).

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as _sum, date_trunc

spark = (
    SparkSession.builder.appName("GoldAggMart")
    .getOrCreate()
)

spark.conf.set("spark.sql.shuffle.partitions", "1")

silver_path = "s3://your-bucket/lakehouse/silver/orders"
gold_sales_by_day_path = "s3://your-bucket/lakehouse/gold/sales_by_day"
gold_top_products_path = "s3://your-bucket/lakehouse/gold/top_products"

df_silver = spark.read.format("delta").load(silver_path)

df_silver = df_silver.withColumn(
    "line_total", col("unit_price") * col("quantity")
)

# 1. Daily revenue by country
sales_by_day = (
    df_silver.groupBy(
        date_trunc("day", col("order_ts")).alias("order_day"),
        col("country"),
    )
    .agg(_sum("line_total").alias("revenue"))
)

(
    sales_by_day.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(gold_sales_by_day_path)
)

# 2. Top products by revenue
top_products = (
    df_silver.groupBy("product_id", "product_name", "category")
    .agg(_sum("line_total").alias("revenue"))
)

(
    top_products.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(gold_top_products_path)
)
