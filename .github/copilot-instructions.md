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

## CI/CD conventions (Databricks Asset Bundle)
- **Deploy ≠ run.** Deployment only *registers* the bundle (notebooks, Lakeflow
  pipeline, scheduled job). Never run the medallion job as part of a deploy step.
  The pipeline executes on its schedule or via the manual `run-pipeline` workflow.
- Workflows:
  - `ci.yml` — on PR: ruff + `compileall` + data-gen smoke + `bundle validate`
    for BOTH targets, then a non-blocking Gemini notebook review. No deploy.
  - `cd-dev.yml` — on merge to main: `bundle deploy -t dev` only.
  - `cd-prod.yml` — on `v*.*.*` tag: `bundle deploy -t prod` behind the `prod`
    GitHub environment (required reviewer).
  - `run-pipeline.yml` — manual `workflow_dispatch` to run `medallion_job` on a
    chosen target.
- Every deploy/run job sets `DATABRICKS_HOST` + `DATABRICKS_TOKEN` from secrets,
  installs the CLI via `databricks/setup-cli@main`, and uses a `concurrency` group.
- AI steps (Gemini) are always `continue-on-error: true` — value-add, not a gate.
- Serverless-safe code only: do NOT read blocked confs like
  `spark.databricks.job.runId` (fails on Spark Connect); derive batch ids locally.
- Use `try_to_timestamp` / `try_cast` for parsing untrusted source columns so
  malformed values route to quarantine instead of failing under ANSI mode.

## Governance / identity
- Unity Catalog objects (`nordic_fashion` + schemas + volumes) are owned by the
  project owner identity; grant least privilege, never rely on admin-group
  membership for UC access (membership ≠ UC privileges).
- Never commit secrets, PATs, or personal/work emails. Identities are managed via
  the `DATABRICKS_TOKEN` GitHub secret and local CLI profiles only.

## Review focus
When reviewing notebooks or pipeline code, flag:
1. Missing DQ expectations on Silver tables
2. Hardcoded catalog / schema names (should use variables)
3. PII columns without tags
4. Gold marts without a stakeholder comment
5. `trigger(continuous=True)` on Lakeflow — always use `availableNow` unless streaming SLA is explicit
6. A deploy workflow step that also *runs* a job (violates deploy ≠ run)
7. Reading Spark Connect-blocked configs, or `to_timestamp`/`cast` on raw source
   columns without a `try_` variant
