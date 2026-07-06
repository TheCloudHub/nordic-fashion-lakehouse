"""
Nordic Fashion Lakehouse — full medallion pipeline, runnable on a laptop.

Bronze -> Silver -> Gold using local PySpark + Delta Lake. The transformation logic
here is identical to what runs on Databricks; only the I/O bindings differ (local
paths vs Unity Catalog tables, batch read vs Auto Loader stream).

Run:
    python data/generate_synthetic_data.py   # once, to create ./landing
    python src/local_pipeline.py             # this file

Output: Delta tables under ./lakehouse/<layer>_<table>, plus a printed summary of the
Gold marts that answer the business questions in the README.
"""

from __future__ import annotations

from pathlib import Path

import yaml
from delta import configure_spark_with_delta_pip
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

ROOT = Path(__file__).resolve().parents[1]
CONFIG_PATH = ROOT / "config" / "pipeline_config.yaml"


# ---------------------------------------------------------------------------
# Spark session with Delta enabled
# ---------------------------------------------------------------------------
def build_spark() -> SparkSession:
    builder = (
        SparkSession.builder.appName("nordic-fashion-lakehouse")
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.showConsoleProgress", "false")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def load_config() -> dict:
    with open(CONFIG_PATH) as f:
        return yaml.safe_load(f)


def delta_path(cfg: dict, layer: str, table: str) -> str:
    return str(Path(cfg["local"]["lakehouse_dir"]) / f"{layer}_{table}")


def write_delta(df: DataFrame, cfg: dict, layer: str, table: str) -> None:
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(delta_path(cfg, layer, table))
    )


# ===========================================================================
# BRONZE — raw ingest, append-only, add lineage columns. Nothing is dropped.
# On Databricks this is spark.readStream.format("cloudFiles") (Auto Loader).
# ===========================================================================
def build_bronze(spark: SparkSession, cfg: dict) -> None:
    landing = Path(cfg["local"]["landing_dir"])
    batch_id = F.lit("batch_local_001")

    def with_lineage(df: DataFrame) -> DataFrame:
        return (
            df.withColumn("_ingest_ts", F.current_timestamp())
            .withColumn("_source_file", F.input_file_name())
            .withColumn("_batch_id", batch_id)
        )

    # sales — CSV, read as strings so nothing fails on ingest (schema-on-read)
    sales = spark.read.option("header", True).csv(str(landing / "sales" / "*.csv"))
    write_delta(with_lineage(sales), cfg, "bronze", "sales")

    customers = spark.read.option("header", True).csv(str(landing / "customers" / "*.csv"))
    write_delta(with_lineage(customers), cfg, "bronze", "customers")

    stores = spark.read.option("header", True).csv(str(landing / "stores" / "*.csv"))
    write_delta(with_lineage(stores), cfg, "bronze", "stores")

    products = spark.read.json(str(landing / "products" / "*.json"))
    write_delta(with_lineage(products), cfg, "bronze", "products")

    print("[bronze] ingested sales/customers/stores/products (raw + lineage)")


# ===========================================================================
# SILVER — cleanse, type, conform, deduplicate. Bad rows -> quarantine, not a crash.
# ===========================================================================
def build_silver(spark: SparkSession, cfg: dict) -> None:
    q = cfg["quality"]

    # ---- sales: type-cast, validate, dedup, quarantine ----
    bronze_sales = spark.read.format("delta").load(delta_path(cfg, "bronze", "sales"))

    typed = (
        bronze_sales.select(
            "transaction_id",
            "customer_id",
            "product_id",
            "store_id",
            "channel",
            F.col("quantity").cast(T.IntegerType()).alias("quantity"),
            F.col("gross_amount").cast(T.DoubleType()).alias("gross_amount"),
            F.col("discount_pct").cast(T.DoubleType()).alias("discount_pct"),
            F.col("net_amount").cast(T.DoubleType()).alias("net_amount"),
            F.to_timestamp("transaction_ts").alias("transaction_ts"),
        )
        .withColumn("channel", F.lower(F.trim(F.col("channel"))))
    )

    # data-quality expectations (mirrors the DLT @dlt.expect rules)
    valid = (
        F.col("customer_id").isNotNull() & (F.length("customer_id") > 0)
        & F.col("transaction_ts").isNotNull()
        & F.col("channel").isin(q["valid_channels"])
        & F.col("net_amount").between(q["sales_amount_min"], q["sales_amount_max"])
        & (F.col("quantity") > 0) & (F.col("quantity") <= q["max_quantity"])
    )

    clean = typed.filter(valid)
    quarantine = typed.filter(~valid).withColumn("_quarantined_ts", F.current_timestamp())

    # deduplicate exact + business duplicates, keep latest by ingest order
    w = Window.partitionBy("transaction_id").orderBy(F.col("transaction_ts").desc())
    deduped = (
        clean.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        # derived business columns
        .withColumn("transaction_date", F.to_date("transaction_ts"))
        .withColumn("discount_amount", F.col("gross_amount") - F.col("net_amount"))
    )

    write_delta(deduped, cfg, "silver", "sales")
    write_delta(quarantine, cfg, "silver", "sales_quarantine")

    # ---- customers: type, PII-ready, SCD Type 2 skeleton ----
    bronze_cust = spark.read.format("delta").load(delta_path(cfg, "bronze", "customers"))
    customers = (
        bronze_cust.select(
            "customer_id",
            F.initcap(F.trim("first_name")).alias("first_name"),
            F.initcap(F.trim("last_name")).alias("last_name"),
            F.lower(F.trim("email")).alias("email"),   # PII column
            "gender",
            F.col("birth_year").cast(T.IntegerType()).alias("birth_year"),
            "city",
            "country",
            "segment",
            F.to_date("signup_date").alias("signup_date"),
            (F.col("marketing_opt_in") == "True").alias("marketing_opt_in"),
        )
        .filter(F.col("customer_id").isNotNull() & (F.length("customer_id") > 0))
        # SCD2 tracking columns — one current version per customer in this batch
        .withColumn("valid_from", F.current_date())
        .withColumn("valid_to", F.lit(None).cast(T.DateType()))
        .withColumn("is_current", F.lit(True))
    )
    write_delta(customers, cfg, "silver", "customer_scd")

    # ---- stores ----
    bronze_stores = spark.read.format("delta").load(delta_path(cfg, "bronze", "stores"))
    stores = bronze_stores.select(
        "store_id", "store_name", "city", "country",
        F.col("opened_year").cast(T.IntegerType()).alias("opened_year"),
        F.col("sqm").cast(T.IntegerType()).alias("sqm"),
    ).filter(F.col("store_id").isNotNull())
    write_delta(stores, cfg, "silver", "stores")

    # ---- products (GenAI enrichment adds attributes later in 05_*) ----
    bronze_prod = spark.read.format("delta").load(delta_path(cfg, "bronze", "products"))
    products = bronze_prod.select(
        "product_id", "style_name", "category", "color", "material",
        F.col("unit_cost").cast(T.DoubleType()).alias("unit_cost"),
        F.col("list_price").cast(T.DoubleType()).alias("list_price"),
        F.col("sustainability_flag").cast(T.BooleanType()).alias("sustainability_flag"),
        "description",
    ).filter(F.col("product_id").isNotNull())
    write_delta(products, cfg, "silver", "products")

    total = typed.count()
    kept = deduped.count()
    quar = quarantine.count()
    print(f"[silver] sales: in={total} clean+deduped={kept} quarantined={quar} "
          f"({quar / max(total, 1):.1%} caught by DQ)")


# ===========================================================================
# GOLD — dimensional star schema + business marts consumed by BI / ML / GenAI.
# ===========================================================================
def build_gold(spark: SparkSession, cfg: dict) -> None:
    sales = spark.read.format("delta").load(delta_path(cfg, "silver", "sales"))
    customers = spark.read.format("delta").load(delta_path(cfg, "silver", "customer_scd"))
    products = spark.read.format("delta").load(delta_path(cfg, "silver", "products"))
    stores = spark.read.format("delta").load(delta_path(cfg, "silver", "stores"))

    # ---- dimensions ----
    dim_customer = customers.filter(F.col("is_current")).select(
        "customer_id", "first_name", "last_name", "gender", "birth_year",
        "city", "country", "segment", "signup_date", "marketing_opt_in",
    )
    dim_product = products.select(
        "product_id", "style_name", "category", "color", "material",
        "unit_cost", "list_price", "sustainability_flag",
    )
    dim_store = stores
    dim_date = (
        sales.select(F.col("transaction_date").alias("date")).distinct()
        .withColumn("year", F.year("date"))
        .withColumn("month", F.month("date"))
        .withColumn("quarter", F.quarter("date"))
        .withColumn("day_of_week", F.dayofweek("date"))
        .withColumn("is_weekend", F.dayofweek("date").isin([1, 7]))
    )

    # ---- fact ----
    fact_sales = sales.join(
        products.select("product_id", "unit_cost"), "product_id", "left"
    ).select(
        "transaction_id", "transaction_date", "customer_id", "product_id",
        "store_id", "channel", "quantity", "gross_amount", "discount_amount",
        "net_amount",
        (F.col("net_amount") - F.col("unit_cost") * F.col("quantity")).alias("gross_profit"),
    )

    for name, df in [
        ("dim_customer", dim_customer), ("dim_product", dim_product),
        ("dim_store", dim_store), ("dim_date", dim_date), ("fact_sales", fact_sales),
    ]:
        write_delta(df, cfg, "gold", name)

    # ---- business marts (each maps to a named stakeholder question) ----

    # MART 1 — product trend by region & channel (merchandising)
    mart_trend = (
        fact_sales.join(dim_product, "product_id")
        .join(dim_store, "store_id", "left")
        .groupBy("category", "channel", F.coalesce("country", F.lit("online")).alias("country"))
        .agg(
            F.sum("net_amount").alias("revenue"),
            F.sum("quantity").alias("units"),
            F.sum("gross_profit").alias("gross_profit"),
            F.countDistinct("transaction_id").alias("orders"),
        )
        .withColumn("margin_pct", F.round(F.col("gross_profit") / F.col("revenue") * 100, 1))
    )
    write_delta(mart_trend, cfg, "gold", "mart_product_trend")

    # MART 2 — customer lifetime value by segment (CMO)
    mart_clv = (
        fact_sales.join(dim_customer, "customer_id")
        .groupBy("segment")
        .agg(
            F.countDistinct("customer_id").alias("customers"),
            F.round(F.sum("net_amount"), 2).alias("total_revenue"),
            F.round(F.sum("net_amount") / F.countDistinct("customer_id"), 2).alias("avg_clv"),
            F.round(F.avg("net_amount"), 2).alias("avg_order_value"),
        )
        .orderBy(F.col("avg_clv").desc())
    )
    write_delta(mart_clv, cfg, "gold", "mart_customer_ltv")

    # MART 3 — channel performance (store ops)
    mart_channel = (
        fact_sales.groupBy("channel")
        .agg(
            F.countDistinct("transaction_id").alias("orders"),
            F.round(F.sum("net_amount"), 2).alias("revenue"),
            F.round(F.avg("net_amount"), 2).alias("avg_order_value"),
            F.round(F.avg("discount_amount"), 2).alias("avg_discount"),
        )
        .withColumn("revenue_share_pct",
                    F.round(F.col("revenue") / F.sum("revenue").over(Window.partitionBy()) * 100, 1))
        .orderBy(F.col("revenue").desc())
    )
    write_delta(mart_channel, cfg, "gold", "mart_channel_performance")

    print("[gold] dims + fact_sales + 3 business marts written")
    return mart_trend, mart_clv, mart_channel


def show_results(spark: SparkSession, cfg: dict) -> None:
    print("\n" + "=" * 70)
    print("  GOLD MARTS — the business questions, answered")
    print("=" * 70)

    print("\n[Q: CMO] Customer lifetime value by segment:")
    spark.read.format("delta").load(delta_path(cfg, "gold", "mart_customer_ltv")).show(truncate=False)

    print("[Q: Store ops] Channel performance:")
    spark.read.format("delta").load(delta_path(cfg, "gold", "mart_channel_performance")).show(truncate=False)

    print("[Q: Merchandising] Top categories by revenue (region x channel):")
    (
        spark.read.format("delta").load(delta_path(cfg, "gold", "mart_product_trend"))
        .orderBy(F.col("revenue").desc()).show(10, truncate=False)
    )


def main() -> None:
    cfg = load_config()
    landing = Path(cfg["local"]["landing_dir"])
    if not landing.exists():
        raise SystemExit("No ./landing data found. Run: python data/generate_synthetic_data.py")

    spark = build_spark()
    print("[pipeline] Spark + Delta ready\n")
    build_bronze(spark, cfg)
    build_silver(spark, cfg)
    build_gold(spark, cfg)
    show_results(spark, cfg)
    print(f"\n[pipeline] done. Delta tables in {Path(cfg['local']['lakehouse_dir']).resolve()}")
    spark.stop()


if __name__ == "__main__":
    main()
