# Copilot instructions for the Nordic Fashion Lakehouse project.
# Copilot reads this for context when reviewing code and suggesting changes.

## Project
Databricks medallion lakehouse for a Nordic omnichannel fashion retailer.
Bronze -> Silver -> Gold -> GenAI enrichment, governed by Unity Catalog.

## Stack
- PySpark + Delta Lake (Databricks runtime)
- Lakeflow (Delta Live Tables) declarative pipeline
- Unity Catalog: catalog `nordic_fashion`, schemas `bronze` / `silver` / `gold`
- Databricks Asset Bundle for IaC deploy
- Python 3.11 for local scripts

## Conventions
- Every Silver table must have a corresponding quarantine table (`*_quarantine`)
- Data-quality expectations use `@dlt.expect_or_drop` (not asserts)
- All PII columns must carry a `(pii)` comment and be tagged in Unity Catalog
- Gold marts are named `mart_<business_domain>` and map to a named stakeholder
- Config lives in `config/pipeline_config.yaml` — never hardcode paths or thresholds

## What good looks like
- Bronze: schema-on-read, append-only, lineage columns `_ingest_ts / _source_file / _batch_id`
- Silver: typed, deduped, SCD2 for slowly-changing dims, DQ expectations
- Gold: Kimball star schema, marts with business-oriented column names
- No magic numbers in transformations — reference config values

## Review focus
When reviewing notebooks or pipeline code, flag:
1. Missing DQ expectations on Silver tables
2. Hardcoded catalog / schema names (should use variables)
3. PII columns without tags
4. Gold marts without a stakeholder comment
5. `trigger(continuous=True)` on Lakeflow — always use `availableNow` unless streaming SLA is explicit
