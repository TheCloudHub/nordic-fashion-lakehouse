# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Gold: Dimensional Model + Business Marts
# MAGIC
# MAGIC A Kimball-style star schema (`dim_*` + `fact_sales`) plus curated business marts.
# MAGIC Each mart maps to a **named stakeholder question** — this is how you demonstrate
# MAGIC "outcomes the business can measure" rather than a pile of tables.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark.sql("USE CATALOG nordic_fashion")

sales = spark.table("silver.sales")
customers = spark.table("silver.customer_scd").filter("is_current = true")
products = spark.table("silver.products")
stores = spark.table("silver.stores")

# COMMAND ----------

# MAGIC %md ## Dimensions

# COMMAND ----------

dim_customer = customers.select(
    "customer_id", "first_name", "last_name", "gender", "birth_year",
    "city", "country", "segment", "signup_date", "marketing_opt_in")
dim_customer.write.mode("overwrite").saveAsTable("gold.dim_customer")

dim_product = products.select(
    "product_id", "style_name", "category", "color", "material",
    "unit_cost", "list_price", "sustainability_flag")
dim_product.write.mode("overwrite").saveAsTable("gold.dim_product")

stores.write.mode("overwrite").saveAsTable("gold.dim_store")

dim_date = (sales.select(F.col("transaction_date").alias("date")).distinct()
    .withColumn("year", F.year("date")).withColumn("month", F.month("date"))
    .withColumn("quarter", F.quarter("date")).withColumn("day_of_week", F.dayofweek("date"))
    .withColumn("is_weekend", F.dayofweek("date").isin([1, 7])))
dim_date.write.mode("overwrite").saveAsTable("gold.dim_date")

# COMMAND ----------

# MAGIC %md ## Fact

# COMMAND ----------

fact_sales = (sales.join(products.select("product_id", "unit_cost"), "product_id", "left")
    .select("transaction_id", "transaction_date", "customer_id", "product_id",
            "store_id", "channel", "quantity", "gross_amount", "discount_amount", "net_amount",
            (F.col("net_amount") - F.col("unit_cost") * F.col("quantity")).alias("gross_profit")))
fact_sales.write.mode("overwrite").saveAsTable("gold.fact_sales")

# COMMAND ----------

# MAGIC %md ## Business marts

# COMMAND ----------

# Merchandising: product trend by region & channel
(fact_sales.join(dim_product, "product_id").join(stores, "store_id", "left")
    .groupBy("category", "channel", F.coalesce("country", F.lit("online")).alias("country"))
    .agg(F.sum("net_amount").alias("revenue"), F.sum("quantity").alias("units"),
         F.sum("gross_profit").alias("gross_profit"),
         F.countDistinct("transaction_id").alias("orders"))
    .withColumn("margin_pct", F.round(F.col("gross_profit") / F.col("revenue") * 100, 1))
    .write.mode("overwrite").saveAsTable("gold.mart_product_trend"))

# CMO: customer lifetime value by segment
(fact_sales.join(dim_customer, "customer_id").groupBy("segment")
    .agg(F.countDistinct("customer_id").alias("customers"),
         F.round(F.sum("net_amount"), 2).alias("total_revenue"),
         F.round(F.sum("net_amount") / F.countDistinct("customer_id"), 2).alias("avg_clv"),
         F.round(F.avg("net_amount"), 2).alias("avg_order_value"))
    .write.mode("overwrite").saveAsTable("gold.mart_customer_ltv"))

# Store ops: channel performance
(fact_sales.groupBy("channel")
    .agg(F.countDistinct("transaction_id").alias("orders"),
         F.round(F.sum("net_amount"), 2).alias("revenue"),
         F.round(F.avg("net_amount"), 2).alias("avg_order_value"),
         F.round(F.avg("discount_amount"), 2).alias("avg_discount"))
    .withColumn("revenue_share_pct",
                F.round(F.col("revenue") / F.sum("revenue").over(Window.partitionBy()) * 100, 1))
    .write.mode("overwrite").saveAsTable("gold.mart_channel_performance"))

# COMMAND ----------

display(spark.table("gold.mart_customer_ltv").orderBy(F.desc("avg_clv")))
display(spark.table("gold.mart_channel_performance").orderBy(F.desc("revenue")))
