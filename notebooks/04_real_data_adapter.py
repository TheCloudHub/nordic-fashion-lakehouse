# Databricks notebook source
# MAGIC %md
# MAGIC # 04 — Real-data adapter (optional): /databricks-datasets/retail-org
# MAGIC
# MAGIC Swap the synthetic source for the **real retail dataset already mounted in every
# MAGIC Databricks workspace** — no upload needed. This notebook maps that schema onto the
# MAGIC same `bronze.*` tables the rest of the pipeline expects, so Silver/Gold/GenAI run
# MAGIC unchanged.
# MAGIC
# MAGIC Talking point: "the medallion contract is stable — I can change sources without
# MAGIC rewriting downstream. That decoupling is the whole point of the layered design."
# MAGIC
# MAGIC Explore what's available first:
# MAGIC ```python
# MAGIC display(dbutils.fs.ls("/databricks-datasets/retail-org/"))
# MAGIC ```

# COMMAND ----------

from pyspark.sql import functions as F

spark.sql("USE CATALOG nordic_fashion")
BASE = "/databricks-datasets/retail-org"


def with_lineage(df):
    return (df.withColumn("_ingest_ts", F.current_timestamp())
              .withColumn("_source_file", F.lit(BASE))
              .withColumn("_batch_id", F.lit("retail_org_adapter")))

# COMMAND ----------

# MAGIC %md ## Map sales_orders -> bronze.sales (shape to our contract)

# COMMAND ----------

orders = spark.read.option("header", True).csv(f"{BASE}/sales_orders/")
# NOTE: adjust column names to the actual dataset; this shows the mapping pattern.
sales = orders.select(
    F.col("order_number").alias("transaction_id"),
    F.col("customer_id").cast("string").alias("customer_id"),
    F.lit("P00001").alias("product_id"),        # join to a real product key if present
    F.lit("").alias("store_id"),
    F.lit("web").alias("channel"),
    F.lit(1).alias("quantity"),
    F.col("total_price").cast("double").alias("gross_amount"),
    F.lit(0.0).alias("discount_pct"),
    F.col("total_price").cast("double").alias("net_amount"),
    F.current_timestamp().cast("string").alias("transaction_ts"),
)
with_lineage(sales).write.mode("overwrite").saveAsTable("bronze.sales")

# COMMAND ----------

# MAGIC %md ## Map customers -> bronze.customers

# COMMAND ----------

cust = spark.read.option("header", True).csv(f"{BASE}/customers/")
customers = cust.select(
    F.col("customer_id").cast("string").alias("customer_id"),
    F.split("customer_name", " ").getItem(0).alias("first_name"),
    F.split("customer_name", " ").getItem(1).alias("last_name"),
    F.lit(None).cast("string").alias("email"),
    F.lit("U").alias("gender"),
    F.lit(1990).alias("birth_year"),
    F.col("city").alias("city"),
    F.col("state").alias("country"),
    F.lit("New").alias("segment"),
    F.current_date().cast("string").alias("signup_date"),
    F.lit("True").alias("marketing_opt_in"),
)
with_lineage(customers).write.mode("overwrite").saveAsTable("bronze.customers")

# COMMAND ----------

# MAGIC %md
# MAGIC After running this adapter, run `02_silver_transform` and `03_gold_dimensional`
# MAGIC as-is. The point isn't a perfect mapping — it's showing that the medallion
# MAGIC **contract** insulates downstream layers from source changes.
