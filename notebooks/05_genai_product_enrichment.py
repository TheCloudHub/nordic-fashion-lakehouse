# Databricks notebook source
# MAGIC %md
# MAGIC # 05 — GenAI Product Enrichment (the "AI-Builder" layer)
# MAGIC
# MAGIC The product catalog arrives as **messy free-text descriptions**. Merchandising and
# MAGIC search want **structured attributes** (fit, care, occasion, style keywords) and a
# MAGIC clean marketing blurb. We do this *inside the lakehouse* with Databricks
# MAGIC **`ai_query`** against a Foundation Model endpoint — governed, batched, and
# MAGIC lineage-tracked, not a bolted-on external service.
# MAGIC
# MAGIC This is the "move beyond PoC to measurable outcomes" story: better structured
# MAGIC attributes → better on-site search & filtering → higher conversion.
# MAGIC
# MAGIC > Two paths below: (A) native `ai_query` SQL on Databricks, and (B) a portable
# MAGIC > Python UDF fallback so the pattern is clear even without a model endpoint.

# COMMAND ----------

# Target catalog/schema are injected by the job (base_parameters) so the same
# notebook works for dev (nordic_fashion) and prod (nordic_fashion_prod). Defaults
# keep it runnable interactively.
dbutils.widgets.text("catalog", "nordic_fashion")
dbutils.widgets.text("target_schema", "nordic_fashion")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("target_schema")
SILVER_PRODUCTS = f"{CATALOG}.{SCHEMA}.silver_products"
GOLD_ENRICHED = f"{CATALOG}.{SCHEMA}.gold_dim_product_enriched"
print(f"Enriching {SILVER_PRODUCTS} -> {GOLD_ENRICHED}")

spark.sql(f"USE CATALOG {CATALOG}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Path A — Native `ai_query` (recommended on Databricks)
# MAGIC Batch LLM inference over a Delta table with a single SQL function. Structured
# MAGIC output via `responseFormat` keeps results schema-valid for downstream joins.
# MAGIC
# MAGIC `ai_query` requires a **single top-level field** in `responseFormat`, so the
# MAGIC five attributes are nested under one `attributes` struct. This path is wrapped
# MAGIC so that if no Foundation Model endpoint is available (e.g. trial workspace) the
# MAGIC job degrades gracefully to the deterministic Path B below instead of failing.

# COMMAND ----------

ai_query_ok = False
try:
    spark.sql(
        f"""
        CREATE OR REPLACE TABLE {GOLD_ENRICHED} AS
        SELECT
          p.*,
          ai_query(
            'databricks-meta-llama-3-3-70b-instruct',
            CONCAT(
              'Extract fashion attributes as JSON with keys ',
              '{{fit, care, occasion, style_keywords[], marketing_blurb}}. ',
              'Product: ', p.style_name, '. Category: ', p.category,
              '. Material: ', p.material, '. Description: ', p.description
            ),
            responseFormat => 'STRUCT<attributes:STRUCT<fit:STRING, care:STRING, occasion:STRING, style_keywords:ARRAY<STRING>, marketing_blurb:STRING>>'
          ) AS ai_attributes
        FROM {SILVER_PRODUCTS} p
        """
    )
    ai_query_ok = True
    print("ai_query enrichment succeeded — gold_dim_product_enriched written via Foundation Model.")
except Exception as error:  # noqa: BLE001 - degrade to the portable path, never fail the job
    print(
        "ai_query unavailable ("
        f"{type(error).__name__}); falling back to the deterministic Path B. "
        f"Detail: {str(error)[:200]}"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Path B — Portable fallback (deterministic, no endpoint needed)
# MAGIC Same *shape* of output using rules, so the enrichment stage runs anywhere
# MAGIC (local demo, Free Edition without model serving). Runs only when Path A's
# MAGIC `ai_query` endpoint was not available.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import types as T

schema = T.StructType([
    T.StructField("fit", T.StringType()),
    T.StructField("care", T.StringType()),
    T.StructField("occasion", T.StringType()),
    T.StructField("style_keywords", T.ArrayType(T.StringType())),
    T.StructField("marketing_blurb", T.StringType()),
])


@F.udf(schema)
def enrich(style_name, category, material, description):
    d = (description or "").lower()
    fit = next((f for f in ["oversized", "slim", "relaxed", "regular"] if f in d), "regular")
    if "dry clean" in d:
        care = "Dry clean only"
    elif "hand wash" in d:
        care = "Hand wash cold"
    else:
        care = "Machine washable"
    occasion = {
        "Outerwear": "Everyday / Winter", "Knitwear": "Smart casual",
        "Denim": "Casual", "Footwear": "Versatile",
        "Accessories": "Finishing touch", "Basics": "Everyday",
    }.get(category, "Everyday")
    kws = [w for w in ["scandinavian", "minimalist", "timeless", "contemporary"] if w in d]
    kws += [category.lower(), (material or "").split()[-1].lower()]
    blurb = f"{style_name}: {fit} {category.lower()} in {material.lower()}, made for {occasion.lower()}."
    return (fit, care, occasion, list(dict.fromkeys(kws)), blurb)


enriched = (spark.table(SILVER_PRODUCTS)
    .withColumn("ai_attributes",
                enrich("style_name", "category", "material", "description")))

if not ai_query_ok:
    enriched.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(GOLD_ENRICHED)
    display(enriched.select("product_id", "style_name", "ai_attributes").limit(10))
else:
    print("Path A already produced gold_dim_product_enriched; skipping deterministic fallback.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Where this goes next (the architect's roadmap)
# MAGIC - **Vector Search** over `marketing_blurb` → semantic product search & "similar items".
# MAGIC - **RAG assistant** for merchandisers: "show sustainable winter outerwear trending in Sweden".
# MAGIC - **AI/BI Genie** room over the Gold marts so business users self-serve in natural language.
# MAGIC - **Model Serving + Lakehouse Monitoring** to track drift and enrichment quality.
