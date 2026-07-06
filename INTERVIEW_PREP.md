# Interview Prep — Senior Solutions Architect (Nordics), Databricks

This is your companion to the code in this repo. It maps the project to the role,
gives you a **demo script**, **likely questions with strong answers**, and the
**architecture diagrams** to whiteboard. Built around your actual background
(H&M/fashion retail in Stockholm, multi-cloud, GenAI/RAG/agents, FinOps, governance).

---

## 1. Your 90-second positioning statement

> "I've spent the last few years as a lead cloud & AI architect at a global fashion
> retailer here in Stockholm, building the Azure/GCP data and AI backbone, enterprise
> governance, and multi-agent GenAI systems. I think in terms of business outcomes and
> reusable platform patterns, not one-off pipelines. I built this lakehouse to show how
> I'd take a Nordic retailer from fragmented source systems to governed, AI-ready data
> using the medallion architecture, Unity Catalog, and GenAI enrichment — the exact
> Greenfield motion this role is about."

Ties directly to the JD: *Greenfield accounts, executive advisory, reusable patterns,
move beyond PoC to measurable outcomes, AI-Builder mindset.*

---

## 2. The demo script (5-7 minutes, live)

```bash
python data/generate_synthetic_data.py   # "here are 5 messy source systems"
python src/local_pipeline.py             # "one command: Bronze -> Silver -> Gold"
```

Narrate as it runs:
1. **Bronze** — "raw, append-only, nothing dropped, lineage columns added. This is the
   audit + replay layer. On Databricks this is Auto Loader, incremental and exactly-once."
2. **Silver** — point at the printed `quarantined=` count. "I injected 5% dirty data.
   The DQ expectations caught it and routed it to a quarantine table instead of failing
   the pipeline — so SLAs hold while the issue is visible. Customers are SCD Type 2 for
   GDPR history."
3. **Gold** — the printed marts. "Every mart answers a named stakeholder question. This
   is how you show a CFO measurable outcomes, not a pile of tables."
4. **GenAI** (`notebooks/05_*`) — "messy product text becomes structured attributes with
   `ai_query` against a Foundation Model, governed inside the lakehouse. That feeds
   Vector Search and an AI/BI Genie room — the AI-Builder story."

Then flip to `dlt/lakeflow_pipeline.py`: "and this is how I'd productionize it —
declarative, the engine manages dependencies and quality. This is what I'd recommend."

---

## 3. Architecture diagrams to whiteboard

### 3.1 End-to-end lakehouse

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
    S -. enrichment .-> AI
```

### 3.2 Medallion quality gates

```mermaid
flowchart TD
    A[Raw file lands] --> B[Bronze: append + lineage_ts / source_file]
    B --> C{Silver DQ expectations}
    C -->|pass| D[Dedup + type + SCD2] --> E[silver.sales]
    C -->|fail drop rule| Q[silver.sales_quarantine]
    C -->|fail warn rule| E
    E --> F[Gold dims + fact] --> M[Business marts]
    Q -. observability .-> OBS[DQ metrics / alerts]
```

### 3.3 Gold star schema

```mermaid
erDiagram
    dim_customer ||--o{ fact_sales : buys
    dim_product  ||--o{ fact_sales : sold_as
    dim_store    ||--o{ fact_sales : at
    dim_date     ||--o{ fact_sales : on

    fact_sales {
        string transaction_id
        date   transaction_date
        string customer_id
        string product_id
        string store_id
        string channel
        int    quantity
        double net_amount
        double gross_profit
    }
    dim_customer {
        string customer_id
        string segment
        string country
    }
    dim_product {
        string product_id
        string category
        bool   sustainability_flag
    }
    dim_store {
        string store_id
        string country
    }
    dim_date {
        date date
        int  year
        int  month
    }
```

### 3.4 Governance model (Unity Catalog)

```mermaid
flowchart TB
    subgraph UC[Unity Catalog: nordic_fashion]
        BR[schema: bronze]
        SI[schema: silver]
        GO[schema: gold]
    end
    DE[data_engineers] -->|ALL| BR & SI & GO
    AN[analysts] -->|USE + SELECT| GO
    DS[data_scientists] -->|SELECT| SI & GO
    PII[PII tags: email, dob] -. column masks .-> SI
    AUD[system.access.audit] -. lineage + audit .-> UC
```

### 3.5 GenAI enrichment + roadmap

```mermaid
flowchart LR
    P[silver.products<br/>messy free-text] -->|ai_query FM endpoint| E[dim_product_enriched<br/>fit, care, occasion, keywords]
    E --> VS[Vector Search index]
    VS --> RAG[Merchandiser RAG assistant]
    E --> GENIE[AI/BI Genie room]
    E --> SEARCH[On-site semantic search -> conversion lift]
```

---

## 4. Likely questions and strong answers

**Q: Why medallion / why three layers?**
Separation of concerns. Bronze = immutable audit & replay; Silver = trust boundary
(quality, conformance, PII); Gold = business-ready, performance-optimized. Each layer
has a single job, which makes the platform debuggable, governable, and reusable across
teams — the pattern scales from one use case to an enterprise.

**Q: Bronze vs Silver — what actually changes?**
Bronze is schema-on-read and permissive: we never drop data at ingest, we only add
lineage. Silver is where we cast types, enforce expectations, deduplicate, and apply
SCD2. Failing at Silver (not Bronze) means we always keep the raw truth to replay from.

**Q: How do you handle data quality without breaking pipelines?**
Three-tier expectations: warn-and-keep for soft issues, drop-and-quarantine for bad
rows, fail-fast only for non-negotiable invariants. Quarantined rows are queryable and
alertable, so quality is observable instead of silent. Demo shows ~5% caught.

**Q: SCD Type 2 — why and how?**
Customers change segment, opt-in, location. SCD2 keeps history (`valid_from/valid_to/
is_current`) so cohort analysis and GDPR "what did we know when" both work. Implemented
with a Delta `MERGE`: close the changed current row, insert a new current version.

**Q: Batch or streaming?**
Same code, both modes — that's the lakehouse advantage. Auto Loader with
`trigger(availableNow=True)` gives batch economics with streaming semantics; flip to
continuous when latency SLAs demand it. No re-architecture.

**Q: How is this governed for a GDPR-sensitive Nordic customer?**
Unity Catalog: catalog-level isolation per env/BU, least-privilege grants, PII column
tags, column masks and row filters, plus automatic lineage and audit via system tables.
The CISO/DPO conversation happens here, and it's central, not per-table.

**Q: Where does GenAI add measurable value, not just demo value?**
Structured product attributes → better search/filtering → conversion lift. It's batched
`ai_query` inside the governed lakehouse, so cost, lineage, and quality are controlled.
Roadmap: Vector Search, a merchandiser RAG assistant, and an AI/BI Genie room for
self-serve. Measured via adoption + conversion, not "we shipped a chatbot."

**Q: Cost / FinOps?** (your differentiator)
Delta + medallion reduces reprocessing; Auto Loader avoids full rescans; Photon and
liquid clustering cut compute; serverless SQL warehouses right-size to query load. I'd
put unit-economics dashboards on `system.billing.usage` and tie spend to the Gold marts
so cost is attributed to business value — the FinOps discipline I ran at scale before.

**Q: Databricks vs Snowflake / Fabric / BigQuery? (objection handling)**
One platform for engineering, warehousing, ML, and GenAI on open Delta/Iceberg with
Unity Catalog governance across all of it — no stitching a warehouse to a separate ML
and a separate governance tool. For a Greenfield Nordic account that means faster time
to value and one governance boundary. I anticipate the "we already have X" objection by
leading with interoperability (open formats, federation) rather than rip-and-replace.

**Q: How would you run a Greenfield engagement? (the real role)**
Discovery of the highest-value business question first, land a thin end-to-end slice
(one source → Gold mart → a decision someone makes differently), prove it, then abstract
it into a reusable pattern for the next domain. Drive adoption signals, not PoC theatre.
Bring C-level along with outcome framing, bring practitioners along with the reusable
scaffolding.

---

## 5. Map to the job description

| JD requirement | Where this project shows it |
|---|---|
| Data Engineering + Warehousing depth | Medallion, SCD2, star schema, expectations |
| AI-Builder mindset | `ai_query` enrichment + Vector Search / RAG roadmap |
| Reusable patterns & "raise the bar" | Config-driven, one ingest helper, two implementations |
| Measurable outcomes over PoC | Every Gold mart tied to a named stakeholder question |
| Executive advisory / governance | Unity Catalog isolation, PII tags, audit, GDPR angle |
| Execute through ambiguity | Quarantine strategy, schema-on-read Bronze, replayability |
| Nordics context | Nordic cities/data, GDPR framing, fashion-retail domain |

---

## 6. Questions to ask them (shows seniority)

- How do the Nordic Greenfield accounts typically weigh open-format governance vs
  incumbent warehouse lock-in in the first 6 months?
- What does the SA/AE working model look like on a strategic new logo here?
- Where is the biggest gap today between customer PoCs and production adoption, and how
  is the SA team measured on closing it?
- How is Databricks positioning AI/BI Genie and Agent Bricks with Nordic enterprises
  that are cautious about data residency?

---

## 7. Quick reference — commands

```bash
pip install -r requirements.txt
python data/generate_synthetic_data.py
python src/local_pipeline.py
# Databricks: run notebooks 00 -> 01 -> 02 -> 03 -> 05, or the Lakeflow pipeline in dlt/
```
