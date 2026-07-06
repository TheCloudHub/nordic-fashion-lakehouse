# Nordic Fashion Lakehouse — Medallion Architecture on Databricks

> A reference lakehouse for a Nordic omnichannel fashion retailer, built on the
> **Bronze → Silver → Gold** medallion pattern with Delta Lake, Unity Catalog
> governance, a declarative Lakeflow (DLT) pipeline, and a GenAI product-enrichment
> layer.
>
> Built as an interview artefact for the **Senior Solutions Architect (Nordics)** role
> at Databricks. It is deliberately *runnable end-to-end on a laptop* (local PySpark +
> Delta) so it can be demoed live, and it maps 1:1 to the equivalent Databricks
> managed services.

---

## 1. Why this project (the business case)

A fashion retailer runs on fragmented data: POS transactions, e-commerce clickstream,
inventory feeds, a product catalog, and customer profiles spread across systems. The
business questions that don't get answered fast enough:

| Stakeholder | Question | Value if answered |
|---|---|---|
| Merchandising | Which products are trending *by region and channel*? | Reduce markdowns, protect margin |
| Supply chain | Where will we stock out in the next 7 days? | Avoid lost sales / overstock |
| CMO | What is the true customer lifetime value by segment? | Target marketing spend |
| Store ops | Online vs in-store conversion by cohort? | Channel investment decisions |

The lakehouse unifies these into **governed Gold marts** the business can measure,
plus a **GenAI enrichment** step that turns messy product text into structured,
searchable attributes — the "move beyond PoC to measurable outcomes" bar the role asks for.

---

## 2. Architecture

```mermaid
flowchart LR
    subgraph SRC[Source systems]
        POS[POS / stores]
        WEB[E-commerce]
        INV[Inventory]
        CAT[Product catalog]
        CRM[CRM / customers]
    end

    subgraph LH[Databricks Lakehouse - Unity Catalog governed]
        direction LR
        L[(Landing Volume)]
        B[Bronze<br/>raw + lineage]
        S[Silver<br/>clean, conform, SCD2<br/>+ quarantine]
        G[Gold<br/>star schema + marts]
    end

    subgraph CONS[Consumption]
        BI[AI/BI dashboards + Genie]
        ML[ML / forecasting]
        AI[GenAI: Vector Search + RAG]
    end

    POS & WEB & INV & CAT & CRM --> L
    L -->|Auto Loader| B --> S --> G
    G --> BI & ML & AI
    S -. GenAI enrichment .-> AI
```

**Quality gates across the medallion:**

```mermaid
flowchart TD
    A[Raw file lands] --> B[Bronze: append + _ingest_ts / _source_file]
    B --> C{Silver DQ expectations}
    C -->|pass| D[Dedup + type + SCD2] --> E[silver.sales]
    C -->|fail drop rule| Q[silver.sales_quarantine]
    C -->|fail warn rule| E
    E --> F[Gold dims + fact_sales] --> M[Business marts]
    Q -. observability .-> OBS[DQ metrics / alerts]
```

- **Bronze** — raw, append-only, schema-on-read. Nothing dropped. Adds lineage columns
  (`_ingest_ts`, `_source_file`, `_batch_id`). This is your audit + replay layer.
- **Silver** — deduplicated, typed, conformed, PII-tagged. Data-quality *expectations*
  route bad rows to a quarantine table instead of failing the pipeline. Customer
  dimension maintained as **SCD Type 2**.
- **Gold** — dimensional star schema (`dim_customer`, `dim_product`, `dim_store`,
  `dim_date`, `fact_sales`) plus curated **business marts** consumed by BI/AI.

### Two ways it's built (deliberately)
1. **Imperative notebooks** (`notebooks/`) — explicit control, great for teaching the
   pattern and for the interview whiteboard.
2. **Declarative Lakeflow / DLT** (`dlt/lakeflow_pipeline.py`) — the production-grade
   way: expectations, auto-managed dependencies, incremental processing. This is what
   you'd actually recommend to a customer.

---

## 3. Repository layout

```
dbx/
├── README.md                       # you are here
├── INTERVIEW_PREP.md               # role-mapped talking points, likely Qs, demo script
├── TODO.md                         # portal + local setup checklist
├── requirements.txt
├── databricks.yml                  # Asset Bundle: one-command IaC deploy to the portal
├── resources/
│   ├── pipeline.yml                # Lakeflow pipeline resource
│   └── job.yml                     # scheduled Workflow (governance -> pipeline -> GenAI)
├── config/
│   └── pipeline_config.yaml        # single source of truth for paths/catalog/thresholds
├── data/
│   └── generate_synthetic_data.py  # deterministic synthetic fashion-retail source data
├── notebooks/                      # Databricks-ready (# COMMAND ---- cells)
│   ├── 00_setup_unity_catalog.sql
│   ├── 01_bronze_ingestion.py
│   ├── 02_silver_transform.py
│   ├── 03_gold_dimensional.py
│   ├── 04_real_data_adapter.py     # optional: use /databricks-datasets/retail-org
│   └── 05_genai_product_enrichment.py
├── dlt/
│   └── lakeflow_pipeline.py        # declarative end-to-end pipeline with expectations
├── sql/
│   └── analytics_queries.sql       # the business questions above, answered
└── src/
    └── local_pipeline.py           # RUN THIS locally: Bronze→Silver→Gold on your laptop
```

---

## 4. Run it locally (laptop demo — no Databricks account needed)

```bash
cd dbx
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# 1) generate deterministic source data into ./landing
python data/generate_synthetic_data.py

# 2) run the full medallion pipeline on local PySpark + Delta
python src/local_pipeline.py

# 3) inspect the Gold marts it prints, or open the Delta tables in ./lakehouse
```

The same logic runs unchanged on Databricks — swap local paths for Unity Catalog
tables and `spark.readStream.format("cloudFiles")` (Auto Loader) for the batch reader.

## 5. Run it on Databricks (Free Edition works)

1. Create catalog + schemas: run `notebooks/00_setup_unity_catalog.sql`.
2. Upload generated data to a Volume, point `config/pipeline_config.yaml` at it.
3. Either run notebooks `01 → 03` in order, **or** create a Lakeflow pipeline from
   `dlt/lakeflow_pipeline.py`.
4. Run `sql/analytics_queries.sql` in the SQL editor / a dashboard.

### 5.1 Or deploy the whole thing as IaC (Asset Bundle)

The production/DevOps path — notebooks, Lakeflow pipeline, and a scheduled Workflow
deployed together, per environment:

```bash
databricks bundle validate
databricks bundle deploy -t dev
databricks bundle run medallion_job -t dev
```

```mermaid
flowchart LR
    DEV[Git repo] -->|databricks bundle deploy| WS[Workspace]
    subgraph WS[Databricks workspace - per target dev/prod]
        NB[Notebooks]
        PL[Lakeflow pipeline]
        JOB[Scheduled Workflow]
    end
    JOB --> G[00 governance] --> P[Lakeflow Bronze->Silver->Gold] --> AI[05 GenAI enrichment]
```

---

## 6. What this demonstrates for the SA role

- **Data Engineering + Warehousing depth**: medallion, SCD2, star schema, expectations.
- **AI-Builder mindset**: GenAI enrichment integrated into the pipeline, not bolted on.
- **Governance**: Unity Catalog catalog/schema/grants, PII tagging, lineage columns.
- **Business outcomes**: every Gold mart ties to a named stakeholder question.
- **Reusable patterns**: config-driven, two implementations, quarantine strategy —
  exactly the "abstract learnings into reusable patterns" behaviour the role calls for.

See `INTERVIEW_PREP.md` for how to talk through it.
