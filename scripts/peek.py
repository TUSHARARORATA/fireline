#!/usr/bin/env python3
"""Run one read-only Flink SQL query, print what it returns within a few seconds, then delete it.

    python3 scripts/peek.py "SELECT * FROM asset_fire_risk LIMIT 20" [--seconds 40] [--json out.json]

Changelog rows are folded (an UPDATE replaces the row it updates), so an aggregate shows its latest value.
"""

import argparse
import base64
import json
import os
import time
import urllib.request
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def load_env() -> None:
    for line in (ROOT / ".env").read_text().splitlines():
        if "=" in line and not line.startswith("#"):
            key, value = line.split("=", 1)
            os.environ.setdefault(key.strip(), value.strip())


def call(method: str, url: str, body: dict | None = None) -> dict:
    token = base64.b64encode(f"{os.environ['FLINK_API_KEY']}:{os.environ['FLINK_API_SECRET']}".encode()).decode()
    req = urllib.request.Request(url, method=method, data=json.dumps(body).encode() if body else None,
                                 headers={"Authorization": f"Basic {token}", "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=60) as resp:
        raw = resp.read()
        return json.loads(raw) if raw else {}


def peek(sql: str, seconds: int = 40, key: int = 0) -> tuple[list[str], list[list]]:
    """key = how many leading columns identify a row; with key > 0 the newest row per key wins
    (Confluent sends upsert results as UPDATE_AFTER rows without the matching UPDATE_BEFORE)."""
    columns, rows = _peek(sql, seconds)
    if key:
        latest = {}
        for row in rows:
            latest[tuple(map(str, row[:key]))] = row
        rows = list(latest.values())
    return columns, rows


def _peek(sql: str, seconds: int) -> tuple[list[str], list[list]]:
    load_env()
    base = (f"{os.environ['FLINK_REST_ENDPOINT']}/sql/v1/organizations/{os.environ['CONFLUENT_ORG_ID']}"
            f"/environments/{os.environ['CONFLUENT_ENV_ID']}/statements")
    name = f"fl-peek-{uuid.uuid4().hex[:8]}"
    call("POST", base, {"name": name, "spec": {
        "statement": sql, "compute_pool_id": os.environ["FLINK_COMPUTE_POOL"],
        "properties": {"sql.current-catalog": os.environ["FLINK_CATALOG"],
                       "sql.current-database": os.environ["FLINK_DATABASE"]}}})
    columns, rows = [], []
    try:
        deadline = time.time() + seconds
        while time.time() < deadline:
            st = call("GET", f"{base}/{name}")
            phase = st.get("status", {}).get("phase")
            if phase == "FAILED":
                raise RuntimeError(st["status"].get("detail"))
            if phase in ("RUNNING", "COMPLETED"):
                columns = [c["name"] for c in st["status"].get("traits", {}).get("schema", {}).get("columns", [])]
                break
            time.sleep(2)
        url = f"{base}/{name}/results"
        while url and time.time() < deadline:
            page = call("GET", url)
            for item in page.get("results", {}).get("data", []):
                op, row = item.get("op", 0), item["row"]
                if op in (1, 3):  # UPDATE_BEFORE / DELETE: drop the matching earlier row
                    if row in rows:
                        rows.remove(row)
                else:
                    rows.append(row)
            nxt = page.get("metadata", {}).get("next")
            if not nxt:
                break
            url = nxt
            if not page.get("results", {}).get("data"):
                time.sleep(2)
    finally:
        try:
            call("DELETE", f"{base}/{name}")
        except Exception:
            pass
    return columns, rows


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("sql")
    parser.add_argument("--seconds", type=int, default=40)
    parser.add_argument("--key", type=int, default=0, help="leading columns that identify a row (latest wins)")
    parser.add_argument("--json", help="also write the rows to this file as a list of objects")
    args = parser.parse_args()
    columns, rows = peek(args.sql, args.seconds, args.key)
    print(" | ".join(columns))
    for row in rows:
        print(" | ".join("" if v is None else str(v) for v in row))
    print(f"({len(rows)} rows)")
    if args.json:
        Path(args.json).write_text(json.dumps([dict(zip(columns, r)) for r in rows], indent=1))


if __name__ == "__main__":
    main()
