#!/usr/bin/env python3
"""
Run a SQL statement against a Databricks SQL warehouse via the Statement
Execution REST API, and print the result rows as compact JSON.

Used by the agentic CI/CD workflows to fetch live Gold-mart KPIs and DQ metrics
(the `databricks` CLI has no `sql execute` subcommand, so we call the REST API).

Env vars:
  DATABRICKS_HOST          (required) - workspace URL
  DATABRICKS_TOKEN         (required) - PAT
  DATABRICKS_WAREHOUSE_ID  (required) - SQL warehouse id
  DBX_SQL                  (optional) - the SQL statement (or pass as argv[1])

Fails soft: on any error prints {"status": "unavailable", "error": "..."} and
exits 0 so the pipeline stays green (the AI step handles a degraded signal).
"""

from __future__ import annotations

import json
import os
import sys
import time
import urllib.request
import urllib.error

HOST = os.environ.get("DATABRICKS_HOST", "").rstrip("/")
TOKEN = os.environ.get("DATABRICKS_TOKEN", "")
WAREHOUSE = os.environ.get("DATABRICKS_WAREHOUSE_ID", "")


def _post(stmt: str) -> dict:
    body = json.dumps(
        {"statement": stmt, "warehouse_id": WAREHOUSE, "wait_timeout": "30s"}
    ).encode()
    req = urllib.request.Request(
        f"{HOST}/api/2.0/sql/statements",
        data=body,
        method="POST",
        headers={"Authorization": f"Bearer {TOKEN}", "Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.loads(r.read())


def main() -> int:
    stmt = os.environ.get("DBX_SQL", "").strip()
    if not stmt and len(sys.argv) > 1:
        stmt = sys.argv[1]

    if not (HOST and TOKEN and WAREHOUSE and stmt):
        print(json.dumps({"status": "unavailable", "error": "missing config or SQL"}))
        return 0

    try:
        resp = _post(stmt)
        # Poll if the statement is still running
        for _ in range(10):
            state = resp.get("status", {}).get("state")
            if state in ("SUCCEEDED", "FAILED", "CANCELED"):
                break
            time.sleep(3)
            sid = resp.get("statement_id")
            req = urllib.request.Request(
                f"{HOST}/api/2.0/sql/statements/{sid}",
                headers={"Authorization": f"Bearer {TOKEN}"},
            )
            with urllib.request.urlopen(req, timeout=30) as r:
                resp = json.loads(r.read())

        if resp.get("status", {}).get("state") != "SUCCEEDED":
            print(json.dumps({"status": "query_failed", "detail": resp.get("status", {})}))
            return 0

        # DDL / statements with no result set have no manifest columns
        schema = resp.get("manifest", {}).get("schema", {})
        cols = [c["name"] for c in schema.get("columns", [])]
        rows = resp.get("result", {}).get("data_array", []) or []
        if not cols:
            print(json.dumps({"status": "ok"}))
        else:
            print(json.dumps([dict(zip(cols, row)) for row in rows]))
    except urllib.error.HTTPError as e:
        print(json.dumps({"status": "unavailable", "error": f"HTTP {e.code}"}))
    except Exception as e:  # noqa: BLE001
        print(json.dumps({"status": "unavailable", "error": str(e)}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
