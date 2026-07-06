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

spark.sql("USE CATALOG nordic_fashion")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Path A — Native `ai_query` (recommended on Databricks)
# MAGIC Batch LLM inference over a Delta table with a single SQL function. Structured
# MAGIC output via `responseFormat` keeps results schema-valid for downstream joins.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE nordic_fashion.gold_dim_product_enriched AS
# MAGIC SELECT
# MAGIC   p.*,
# MAGIC   ai_query(
# MAGIC     'databricks-meta-llama-3-3-70b-instruct',
# MAGIC     CONCAT(
# MAGIC       'Extract fashion attributes as JSON with keys ',
# MAGIC       '{fit, care, occasion, style_keywords[], marketing_blurb}. ',
# MAGIC       'Product: ', p.style_name, '. Category: ', p.category,
# MAGIC       '. Material: ', p.material, '. Description: ', p.description
# MAGIC     ),
# MAGIC     responseFormat => 'STRUCT<fit:STRING, care:STRING, occasion:STRING, style_keywords:ARRAY<STRING>, marketing_blurb:STRING>'
# MAGIC   ) AS ai_attributes
# MAGIC FROM nordic_fashion.silver_products p;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Path B — Portable fallback (deterministic, no endpoint needed)
# MAGIC Same *shape* of output using rules, so the enrichment stage runs anywhere
# MAGIC (local demo, Free Edition without model serving). Swap for `ai_query` in prod.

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


enriched = (spark.table("nordic_fashion.silver_products")
    .withColumn("ai_attributes",
                enrich("style_name", "category", "material", "description")))

enriched.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("nordic_fashion.gold_dim_product_enriched")
display(enriched.select("product_id", "style_name", "ai_attributes").limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Where this goes next (the architect's roadmap)
# MAGIC - **Vector Search** over `marketing_blurb` → semantic product search & "similar items".
# MAGIC - **RAG assistant** for merchandisers: "show sustainable winter outerwear trending in Sweden".
# MAGIC - **AI/BI Genie** room over the Gold marts so business users self-serve in natural language.
# MAGIC - **Model Serving + Lakehouse Monitoring** to track drift and enrichment quality.
