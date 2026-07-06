---
mode: agent
description: Review a Databricks notebook or pipeline file for medallion architecture quality.
---

You are reviewing a Databricks notebook or Lakeflow pipeline file for the Nordic Fashion Lakehouse.

Review the following code against these rules and produce a concise Markdown report with sections **Passed**, **Warnings**, and **Blockers**:

**Blockers (must fix before merge):**
- Any Silver transformation that drops bad rows without routing them to a `*_quarantine` table
- Hardcoded catalog name (`nordic_fashion`) — must use a variable or bundle target variable
- PII columns (`email`, `birth_year`) written to a table without a Unity Catalog tag comment
- `trigger(continuous=True)` used without an explicit latency SLA comment

**Warnings (should fix):**
- Missing `@dlt.expect` or `@dlt.expect_or_drop` on a Silver table
- Gold mart table without a `comment=` string naming the stakeholder it serves
- `display()` left in production code paths
- No `_ingest_ts` / `_source_file` lineage columns on a Bronze table

**Passed:**
- List rules that are satisfied.

End with a one-line verdict: `APPROVE`, `REQUEST CHANGES`, or `COMMENT`.

Code to review:
${input}
