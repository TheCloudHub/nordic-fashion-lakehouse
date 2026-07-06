# Contributing

Thanks for your interest in improving the Nordic Fashion Lakehouse. This guide covers
local setup, the checks CI runs, and the conventions the codebase follows.

## Prerequisites

- Python 3.11 or 3.12 (PySpark does not yet support 3.13+)
- [Databricks CLI](https://docs.databricks.com/dev-tools/cli/) v0.2x+ (`brew install databricks/tap/databricks`)
- A configured CLI profile for the target workspace (`databricks auth login`)
- `ruff` for linting (`pip install ruff`)

## Local setup

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# generate deterministic source data into ./landing
python data/generate_synthetic_data.py

# run the full medallion pipeline on local PySpark + Delta
python src/local_pipeline.py
```

## Checks CI runs (run these before opening a PR)

The [`ci.yml`](.github/workflows/ci.yml) workflow runs on every pull request and does
**not** deploy or run jobs. Mirror it locally:

```bash
ruff check .                                   # lint
python -m compileall notebooks dlt src data    # syntax check
python data/generate_synthetic_data.py         # data-gen smoke test
databricks bundle validate -t dev              # bundle config valid for dev
databricks bundle validate -t prod             # ...and prod
```

A non-blocking AI review step also comments on the PR; it never gates the merge.

## Branch, commit, and PR flow

1. Branch off `main`.
2. Use clear, conventional commit messages (e.g. `fix(genai): ...`, `feat(prod): ...`).
3. Keep changes focused; update docs when behaviour changes.
4. Open a PR against `main`. CI must be green.
5. On merge to `main`, [`cd-dev.yml`](.github/workflows/cd-dev.yml) deploys the bundle
   to the `dev` target (deploy only, it does not run the job).

## Release / promotion

- Production deploys are gated by a semver tag. Push `vX.Y.Z` to trigger
  [`cd-prod.yml`](.github/workflows/cd-prod.yml), which deploys to the `prod` target
  behind the `prod` GitHub environment (required reviewer).
- Running the medallion pipeline is a separate, deliberate action via the manual
  [`run-pipeline.yml`](.github/workflows/run-pipeline.yml) workflow. **Deploy never runs the job.**

## Codebase conventions

These are enforced in review (see [`.github/copilot-instructions.md`](.github/copilot-instructions.md)):

- Every Silver table has a corresponding `*_quarantine` table.
- Data-quality rules use `@dlt.expect_or_drop` (not asserts).
- PII columns carry a `(pii)` comment and are tagged in Unity Catalog.
- Gold marts are named `mart_<business_domain>` and map to a named stakeholder.
- No hardcoded catalog/schema names or magic numbers, reference variables and
  `config/pipeline_config.yaml`.
- Bronze carries lineage columns `_ingest_ts` / `_source_file` / `_batch_id`.
- Use `try_to_timestamp` / `try_cast` on untrusted source columns so malformed values
  route to quarantine instead of failing under ANSI mode.
- Serverless-safe code only: do not read Spark Connect-blocked confs such as
  `spark.databricks.job.runId`.
- Lakeflow pipelines use `availableNow` triggering unless a streaming SLA is explicit.

## Security

- Never commit secrets, PATs, or personal/work emails. Credentials are provided via
  GitHub secrets (`DATABRICKS_HOST`, `DATABRICKS_TOKEN`, `DATABRICKS_WAREHOUSE_ID`,
  `GEMINI_API_KEY`) and local CLI profiles only.
- Grant least privilege on Unity Catalog objects; do not rely on admin-group
  membership for access.
