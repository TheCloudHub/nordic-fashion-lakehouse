# TODO — Get the Nordic Fashion Lakehouse running

Two tracks. **Track A** = run it on the Databricks portal (what you'll show/talk to in
the interview). **Track B** = run the local laptop demo. Do Track A first; it's the
real story. Track B is a nice "I can run it anywhere" flex if your env is set up.

---

## Track A — Databricks portal (recommended for the interview)

Use **Databricks Free Edition** (https://www.databricks.com/learn/free-edition) — it has
Unity Catalog, SQL, notebooks, and Lakeflow. No cloud account or card needed.

- [ ] **A1. Sign in** to Databricks Free Edition and open the workspace.
- [ ] **A2. Create the catalog + schemas.**
      Open a SQL editor → paste `notebooks/00_setup_unity_catalog.sql` → Run.
      (If Free Edition blocks `CREATE CATALOG`, use the default catalog and just create
      the `bronze` / `silver` / `gold` schemas.)
- [ ] **A3. Generate the source data locally** (needs only Python, no Spark/Java):
      `python data/generate_synthetic_data.py` → creates `./landing`.
- [ ] **A4. Upload data to a Volume.**
      Catalog Explorer → `nordic_fashion.bronze` → create Volume `landing` →
      upload the `customers/ products/ stores/ sales/` folders from `./landing`.
- [ ] **A5. Import the code.**
      Workspace → Import → upload the `notebooks/` folder and `dlt/lakeflow_pipeline.py`.
- [ ] **A6. Run the medallion notebooks in order:** `01 → 02 → 03`.
      Attach to serverless compute; run all cells. Watch the quarantine count in `02`.
- [ ] **A7. Run the GenAI layer** `05_genai_product_enrichment.py`.
      Path A (`ai_query`) needs a Foundation Model endpoint; if unavailable, run Path B
      (the deterministic UDF fallback) — same output shape.
- [ ] **A8. (Optional but impressive) Create a Lakeflow pipeline** from
      `dlt/lakeflow_pipeline.py`, target catalog `nordic_fashion`. Run it and screenshot
      the pipeline DAG + data-quality metrics.
- [ ] **A9. Run the analytics** `sql/analytics_queries.sql` in the SQL editor.
- [ ] **A10. Build one dashboard** (or an AI/BI Genie room) over the Gold marts so you
      can show a business view, not just tables.
- [ ] **A11. Take screenshots** of: the medallion tables in Catalog Explorer, the
      Lakeflow DAG, one dashboard, and the GenAI enriched table. Drop them in the deck.

## Track B — Local laptop demo (optional)

Your machine currently has **Python 3.14 and no Java** → PySpark won't run yet.

- [ ] **B1. Install Java 17** (Temurin): `brew install --cask temurin@17`
      then `export JAVA_HOME=$(/usr/libexec/java_home -v 17)`.
- [ ] **B2. Use Python 3.11 or 3.12** (PySpark 3.5 doesn't support 3.14):
      `brew install python@3.12`
      `python3.12 -m venv .venv && source .venv/bin/activate`
- [ ] **B3. Install deps:** `pip install -r requirements.txt`
- [ ] **B4. Generate data:** `python data/generate_synthetic_data.py`
- [ ] **B5. Run the pipeline:** `python src/local_pipeline.py`
- [ ] **B6. Confirm** the Gold marts print and Delta tables appear in `./lakehouse/`.

---

## Interview readiness (do these regardless of A/B)

- [ ] **P1.** Read `INTERVIEW_PREP.md` end to end.
- [ ] **P2.** Rehearse the 90-second positioning statement (section 1) out loud.
- [ ] **P3.** Practice whiteboarding the 5 Mermaid diagrams from memory (section 3).
- [ ] **P4.** Prepare answers for the "why medallion / DQ / SCD2 / Databricks vs X"
      questions (section 4) — especially the **FinOps** and **Greenfield engagement**
      ones, which are your differentiators.
- [ ] **P5.** Have the 4 "questions to ask them" (section 6) ready to close with.
- [ ] **P6.** Do one dry-run of the live demo (Track A screenshots or Track B run) so
      you can narrate Bronze → Silver → Gold → GenAI in under 7 minutes.
