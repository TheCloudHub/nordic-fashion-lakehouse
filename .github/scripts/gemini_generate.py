#!/usr/bin/env python3
"""
Gemini generation helper for the agentic CI/CD workflows.

Reads a system instruction and a user prompt, calls the Google Gemini API, and
prints the model's text response to stdout. Used by the GitHub Actions workflows
in place of GitHub Models (avoids org-level Models entitlement).

Env vars:
  GEMINI_API_KEY  (required)  - Google AI Studio API key
  GEMINI_MODEL    (optional)  - default: gemini-2.5-flash

Usage:
  GEMINI_SYSTEM="You are ..." GEMINI_PROMPT="Analyse ..." python3 gemini_generate.py
  # or pass prompt on argv:
  python3 gemini_generate.py "Analyse this ..."

On any error it prints a short notice to stdout and exits 0, so a Gemini outage
never fails the pipeline (the AI step is a value-add, not a gate).
"""

from __future__ import annotations

import json
import os
import sys
import urllib.request
import urllib.error

MODEL = os.environ.get("GEMINI_MODEL", "gemini-2.5-flash")
API_KEY = os.environ.get("GEMINI_API_KEY", "")
ENDPOINT = (
    f"https://generativelanguage.googleapis.com/v1beta/models/{MODEL}:generateContent"
)


def main() -> int:
    system = os.environ.get("GEMINI_SYSTEM", "").strip()
    prompt = os.environ.get("GEMINI_PROMPT", "").strip()
    if not prompt and len(sys.argv) > 1:
        prompt = sys.argv[1]

    if not API_KEY:
        print("_(AI step skipped: GEMINI_API_KEY not set)_")
        return 0
    if not prompt:
        print("_(AI step skipped: no prompt provided)_")
        return 0

    body: dict = {
        "contents": [{"role": "user", "parts": [{"text": prompt}]}],
        "generationConfig": {"temperature": 0.3, "maxOutputTokens": 800},
    }
    if system:
        body["systemInstruction"] = {"parts": [{"text": system}]}

    req = urllib.request.Request(
        f"{ENDPOINT}?key={API_KEY}",
        data=json.dumps(body).encode(),
        method="POST",
        headers={"Content-Type": "application/json"},
    )

    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            data = json.loads(resp.read())
        text = data["candidates"][0]["content"]["parts"][0]["text"]
        print(text.strip())
    except urllib.error.HTTPError as e:
        detail = e.read().decode(errors="replace")[:300]
        print(f"_(Gemini API error {e.code}: {detail})_")
    except Exception as e:  # noqa: BLE001 - never fail the pipeline
        print(f"_(Gemini call failed: {e})_")
    return 0


if __name__ == "__main__":
    sys.exit(main())
