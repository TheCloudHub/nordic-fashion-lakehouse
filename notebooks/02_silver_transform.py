# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Silver: Cleanse, Conform, Deduplicate, SCD2
# MAGIC
# MAGIC Silver turns raw Bronze into trustworthy, query-ready data:
# MAGIC - **Type & standardise** (cast strings, lowercase channels, initcap names)
# MAGIC - **Data-quality expectations** — invalid rows routed to a **quarantine** table
# MAGIC   instead of failing the pipeline (keeps SLAs while surfacing issues)
# MAGIC - **Deduplicate** exact + business duplicates
# MAGIC - **SCD Type 2** on the customer dimension (track history, GDPR-friendly)

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

spark.sql("USE CATALOG nordic_fashion")

VALID_CHANNELS = ["store", "web", "app"]
AMOUNT_MIN, AMOUNT_MAX, MAX_QTY = 0.0, 50000.0, 50

# COMMAND ----------

# MAGIC %md ## Sales: type-cast + DQ + dedup

# COMMAND ----------

bronze_sales = spark.table("bronze.sales")

typed = (
    bronze_sales.select(
        "transaction_id", "customer_id", "product_id", "store_id",
        F.lower(F.trim("channel")).alias("channel"),
        F.col("quantity").cast(T.IntegerType()).alias("quantity"),
        F.col("gross_amount").cast(T.DoubleType()).alias("gross_amount"),
        F.col("discount_pct").cast(T.DoubleType()).alias("discount_pct"),
        F.col("net_amount").cast(T.DoubleType()).alias("net_amount"),
        F.try_to_timestamp("transaction_ts").alias("transaction_ts"),
    )
)

valid = (
    F.col("customer_id").isNotNull() & (F.length("customer_id") > 0)
    & F.col("transaction_ts").isNotNull()
    & F.col("channel").isin(VALID_CHANNELS)
    & F.col("net_amount").between(AMOUNT_MIN, AMOUNT_MAX)
    & (F.col("quantity") > 0) & (F.col("quantity") <= MAX_QTY)
)

clean, quarantine = typed.filter(valid), typed.filter(~valid)

w = Window.partitionBy("transaction_id").orderBy(F.col("transaction_ts").desc())
deduped = (
    clean.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
    .withColumn("transaction_date", F.to_date("transaction_ts"))
    .withColumn("discount_amount", F.col("gross_amount") - F.col("net_amount"))
)

deduped.write.mode("overwrite").saveAsTable("silver.sales")
(quarantine.withColumn("_quarantined_ts", F.current_timestamp())
    .write.mode("overwrite").saveAsTable("silver.sales_quarantine"))

print(f"clean={deduped.count()} quarantined={quarantine.count()}")

# COMMAND ----------

# MAGIC %md ## Customer dimension — SCD Type 2 via MERGE
# MAGIC First run creates the table; subsequent runs close changed rows and insert new
# MAGIC versions. This is how you keep customer history for GDPR + cohort analysis.

# COMMAND ----------

incoming = (
    spark.table("bronze.customers")
    .select(
        "customer_id",
        F.initcap(F.trim("first_name")).alias("first_name"),
        F.initcap(F.trim("last_name")).alias("last_name"),
        F.lower(F.trim("email")).alias("email"),
        "gender", F.col("birth_year").cast("int").alias("birth_year"),
        "city", "country", "segment",
        F.to_date("signup_date").alias("signup_date"),
        (F.col("marketing_opt_in") == "True").alias("marketing_opt_in"),
    )
    .filter(F.col("customer_id").isNotNull())
    .withColumn("row_hash", F.sha2(F.concat_ws("||", "segment", "city", "marketing_opt_in"), 256))
)

if not spark.catalog.tableExists("silver.customer_scd"):
    (incoming
        .withColumn("valid_from", F.current_date())
        .withColumn("valid_to", F.lit(None).cast("date"))
        .withColumn("is_current", F.lit(True))
        .write.mode("overwrite").saveAsTable("silver.customer_scd"))
else:
    from delta.tables import DeltaTable
    tgt = DeltaTable.forName(spark, "silver.customer_scd")
    # close rows whose tracked attributes changed
    (tgt.alias("t").merge(
        incoming.alias("s"),
        "t.customer_id = s.customer_id AND t.is_current = true")
     .whenMatchedUpdate(
        condition="t.row_hash <> s.row_hash",
        set={"is_current": "false", "valid_to": "current_date()"})
     .execute())
    # insert new current versions for changed/new customers
    existing = spark.table("silver.customer_scd").filter("is_current = true").select("customer_id", "row_hash")
    changed = incoming.join(existing, ["customer_id", "row_hash"], "left_anti")
    (changed
        .withColumn("valid_from", F.current_date())
        .withColumn("valid_to", F.lit(None).cast("date"))
        .withColumn("is_current", F.lit(True))
        .write.mode("append").saveAsTable("silver.customer_scd"))

# COMMAND ----------

# MAGIC %md ## Products & stores (conform + type)

# COMMAND ----------

(spark.table("bronze.products").select(
    "product_id", "style_name", "category", "color", "material",
    F.col("unit_cost").cast("double"), F.col("list_price").cast("double"),
    F.col("sustainability_flag").cast("boolean"), "description")
 .write.mode("overwrite").saveAsTable("silver.products"))

(spark.table("bronze.stores").select(
    "store_id", "store_name", "city", "country",
    F.col("opened_year").cast("int"), F.col("sqm").cast("int"))
 .write.mode("overwrite").saveAsTable("silver.stores"))

# COMMAND ----------

# MAGIC %md ## Tag PII for governance (Unity Catalog)

# COMMAND ----------

spark.sql("ALTER TABLE silver.customer_scd ALTER COLUMN email SET TAGS ('pii' = 'email')")
spark.sql("ALTER TABLE silver.customer_scd ALTER COLUMN birth_year SET TAGS ('pii' = 'dob')")
