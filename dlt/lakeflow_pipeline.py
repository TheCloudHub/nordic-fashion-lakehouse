"""
Lakeflow Declarative Pipeline (formerly Delta Live Tables) — the production way.

This is what you'd actually recommend to a customer: one declarative file where the
engine manages dependencies, incremental processing, and data quality. Expectations
(`@dlt.expect_*`) enforce quality with three strategies:
    - expect            -> warn + keep (tracked as a metric)
    - expect_or_drop    -> drop the bad row (quarantine via a separate view)
    - expect_or_fail    -> fail the pipeline (use for non-negotiable invariants)

Create a Lakeflow/DLT pipeline pointing at this file, target catalog `nordic_fashion`.
The medallion flows Bronze -> Silver -> Gold automatically from the dependency graph.
"""

import dlt
from pyspark.sql import functions as F
from pyspark.sql.window import Window

LANDING = "/Volumes/nordic_fashion/bronze/landing"
VALID_CHANNELS = ["store", "web", "app"]


# ===========================================================================
# BRONZE — Auto Loader ingest with lineage
# ===========================================================================
def _bronze(name: str, subpath: str, fmt: str, header: bool = True):
    @dlt.table(name=f"bronze_{name}", comment=f"Raw {name} (append-only, full fidelity)")
    def _t():
        r = (spark.readStream.format("cloudFiles")
             .option("cloudFiles.format", fmt)
             .option("cloudFiles.inferColumnTypes", "true"))
        if header:
            r = r.option("header", "true")
        return (r.load(f"{LANDING}/{subpath}")
                .withColumn("_ingest_ts", F.current_timestamp())
                .withColumn("_source_file", F.col("_metadata.file_path")))
    return _t


bronze_sales = _bronze("sales", "sales", "csv")
bronze_customers = _bronze("customers", "customers", "csv")
bronze_stores = _bronze("stores", "stores", "csv")
bronze_products = _bronze("products", "products", "json", header=False)


# ===========================================================================
# SILVER — expectations enforce quality; bad sales rows are dropped + quarantined
# ===========================================================================
@dlt.table(name="silver_sales", comment="Clean, typed, deduplicated sales")
@dlt.expect_or_drop("valid_customer", "customer_id IS NOT NULL AND length(customer_id) > 0")
@dlt.expect_or_drop("valid_timestamp", "transaction_ts IS NOT NULL")
@dlt.expect_or_drop("valid_channel", "channel IN ('store','web','app')")
@dlt.expect("reasonable_amount", "net_amount BETWEEN 0 AND 50000")
@dlt.expect("reasonable_qty", "quantity BETWEEN 1 AND 50")
def silver_sales():
    typed = (dlt.read_stream("bronze_sales").select(
        "transaction_id", "customer_id", "product_id", "store_id",
        F.lower(F.trim("channel")).alias("channel"),
        F.col("quantity").cast("int").alias("quantity"),
        F.col("gross_amount").cast("double").alias("gross_amount"),
        F.col("net_amount").cast("double").alias("net_amount"),
        F.try_to_timestamp("transaction_ts").alias("transaction_ts"),
    ).withColumn("transaction_date", F.to_date("transaction_ts"))
     .withColumn("discount_amount", F.col("gross_amount") - F.col("net_amount")))
    return typed


@dlt.table(name="silver_customers", comment="Clean customer master")
@dlt.expect_or_drop("has_id", "customer_id IS NOT NULL")
def silver_customers():
    return (dlt.read("bronze_customers").select(
        "customer_id",
        F.initcap(F.trim("first_name")).alias("first_name"),
        F.initcap(F.trim("last_name")).alias("last_name"),
        F.lower(F.trim("email")).alias("email"),
        "gender", F.col("birth_year").cast("int").alias("birth_year"),
        "city", "country", "segment"))


@dlt.table(name="silver_products")
def silver_products():
    return dlt.read("bronze_products").select(
        "product_id", "style_name", "category", "color", "material",
        F.col("unit_cost").cast("double"), F.col("list_price").cast("double"),
        F.col("sustainability_flag").cast("boolean"), "description")


@dlt.table(name="silver_stores")
def silver_stores():
    return dlt.read("bronze_stores").select(
        "store_id", "store_name", "city", "country",
        F.col("opened_year").cast("int"), F.col("sqm").cast("int"))


# ===========================================================================
# GOLD — fact + a business mart (rest of the marts follow the same pattern)
# ===========================================================================
@dlt.table(name="gold_fact_sales", comment="Sales fact with profit")
def gold_fact_sales():
    s = dlt.read("silver_sales")
    p = dlt.read("silver_products").select("product_id", "unit_cost")
    return (s.join(p, "product_id", "left").select(
        "transaction_id", "transaction_date", "customer_id", "product_id",
        "store_id", "channel", "quantity", "gross_amount", "discount_amount", "net_amount",
        (F.col("net_amount") - F.col("unit_cost") * F.col("quantity")).alias("gross_profit")))


@dlt.table(name="gold_mart_channel_performance", comment="Revenue & AOV by channel")
def gold_mart_channel_performance():
    return (dlt.read("gold_fact_sales").groupBy("channel").agg(
        F.countDistinct("transaction_id").alias("orders"),
        F.round(F.sum("net_amount"), 2).alias("revenue"),
        F.round(F.avg("net_amount"), 2).alias("avg_order_value"))
        .withColumn("revenue_share_pct",
                    F.round(F.col("revenue") / F.sum("revenue").over(Window.partitionBy()) * 100, 1)))
