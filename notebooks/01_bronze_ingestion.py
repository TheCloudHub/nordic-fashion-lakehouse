# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Bronze Ingestion (Auto Loader)
# MAGIC
# MAGIC Raw, append-only ingestion of source files into the Bronze layer. Full fidelity:
# MAGIC nothing is dropped or reshaped. We add lineage columns (`_ingest_ts`,
# MAGIC `_source_file`, `_batch_id`) so every row is traceable and the layer is replayable.
# MAGIC
# MAGIC On Databricks this uses **Auto Loader** (`cloudFiles`) for incremental,
# MAGIC exactly-once file ingestion with schema evolution — the production pattern.

# COMMAND ----------

CATALOG = "nordic_fashion"
LANDING = "/Volumes/nordic_fashion/bronze/landing"
CHECKPOINT = "/Volumes/nordic_fashion/bronze/_checkpoints"

spark.sql(f"USE CATALOG {CATALOG}")
spark.sql("USE SCHEMA bronze")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reusable Auto Loader ingestion helper
# MAGIC One function, one pattern, applied to every source — a reusable ingestion
# MAGIC pattern that keeps Bronze consistent across feeds.

# COMMAND ----------

from pyspark.sql import functions as F

# Batch id for lineage. On serverless (Spark Connect) reading spark.databricks.job.runId
# is blocked, so we derive a stable id from the wall-clock time instead.
from datetime import datetime, timezone

BATCH_ID = "batch_" + datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")


def ingest(source: str, fmt: str, target_table: str, options: dict | None = None):
    """Stream raw files from a landing subfolder into a Bronze Delta table."""
    reader = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", fmt)
        .option("cloudFiles.schemaLocation", f"{CHECKPOINT}/{target_table}/schema")
        .option("cloudFiles.inferColumnTypes", "true")
    )
    for k, v in (options or {}).items():
        reader = reader.option(k, v)

    df = (
        reader.load(f"{LANDING}/{source}")
        .withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_batch_id", F.lit(BATCH_ID))
    )

    (
        df.writeStream.format("delta")
        .option("checkpointLocation", f"{CHECKPOINT}/{target_table}/write")
        .option("mergeSchema", "true")
        .trigger(availableNow=True)   # batch-like: process all available, then stop
        .toTable(f"{CATALOG}.bronze.{target_table}")
    )


# COMMAND ----------

ingest("sales", "csv", "sales", {"header": "true"})
ingest("customers", "csv", "customers", {"header": "true"})
ingest("stores", "csv", "stores", {"header": "true"})
ingest("products", "json", "products")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validate
# MAGIC Bronze is intentionally permissive — we expect raw/dirty data here. The Silver
# MAGIC layer is where quality is enforced.

# COMMAND ----------

for t in ["sales", "customers", "stores", "products"]:
    n = spark.table(f"bronze.{t}").count()
    print(f"bronze.{t}: {n} rows")

display(spark.table("bronze.sales").limit(10))
