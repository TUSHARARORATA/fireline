#!/usr/bin/env python3
"""Run FireLine's Flink SQL files on Confluent Cloud, one statement at a time.

    python3 scripts/run_sql.py sql/01_sources.sql            # run every statement in the file
    python3 scripts/run_sql.py sql/02_hotspot_exposure.sql --name fireline-exposure

Uses your own `confluent login` session and the environment, compute pool and database in .env.
Statement names must be unique in the environment, so a re-run gets a new suffix.
"""

import argparse
import os
import re
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def load_env() -> None:
    for line in (ROOT / ".env").read_text().splitlines():
        if "=" in line and not line.startswith("#"):
            key, value = line.split("=", 1)
            os.environ.setdefault(key.strip(), value.strip())


def split_statements(text: str) -> list[str]:
    """Split on semicolons that end a line, ignoring comment-only lines and semicolons inside quotes."""
    statements, current, in_quote = [], [], False
    for line in text.splitlines():
        if not in_quote and line.strip().startswith("--"):
            continue
        current.append(line)
        in_quote ^= line.count("'") % 2 == 1
        if not in_quote and line.rstrip().endswith(";"):
            sql = "\n".join(current).strip().rstrip(";").strip()
            if sql:
                statements.append(sql)
            current = []
    tail = "\n".join(current).strip()
    if tail:
        statements.append(tail)
    return statements


def statement_name(sql: str, base: str | None, index: int) -> str:
    if base:
        name = base if index == 0 else f"{base}-{index}"
    else:
        match = re.search(r"(?:TABLE|AGENT|MODEL|TOOL|INTO)\s+(?:IF NOT EXISTS\s+)?`?([\w-]+)`?", sql, re.I)
        name = "fireline-" + (match.group(1) if match else f"stmt-{index}")
    name = re.sub(r"[^a-z0-9-]", "-", name.lower())
    return f"{name}-{int(time.time()) % 100000}"


def run(sql: str, name: str) -> bool:
    cmd = [
        "confluent", "flink", "statement", "create", name,
        "--sql", sql,
        "--compute-pool", os.environ["FLINK_COMPUTE_POOL"],
        "--database", os.environ["FLINK_DATABASE"],
        "--environment", os.environ["CONFLUENT_ENV_ID"],
        "--wait",
    ]
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=600)
    out = (result.stdout + result.stderr).strip()
    status = re.search(r"Status\s*\|\s*(\w+)", out)
    detail = re.search(r"Status Detail\s*\|\s*(.+)", out)
    print(f"  {name}: {status.group(1) if status else 'exit ' + str(result.returncode)}"
          + (f" - {detail.group(1).strip()[:400]}" if detail and detail.group(1).strip() else ""))
    if result.returncode != 0 and not status:
        print("   ", out[-800:])
    return result.returncode == 0 and (not status or status.group(1) in ("COMPLETED", "RUNNING"))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("files", nargs="+")
    parser.add_argument("--name", help="statement name (default: from the table name)")
    args = parser.parse_args()
    load_env()
    ok = True
    for file in args.files:
        print(f"{file}:")
        for i, sql in enumerate(split_statements(Path(file).read_text())):
            ok = run(sql, statement_name(sql, args.name, i)) and ok
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
