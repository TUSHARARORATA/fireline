"""Save the feedback-loop proof (sql/07_feedback_proof.sql) as docs/data/feedback_proof.json.

    uv run --python 3.12 --no-project python scripts/peek.py \
        "SELECT asset_id, asset_name, action, evidence FROM fire_actions_after_feedback" --json /tmp/after.json
    uv run --python 3.12 --no-project python scripts/save_feedback_proof.py /tmp/after.json

"before" is read from fire_actions (Lightning); "after" is the agent run made once the control room's dismissals were in Kafka.
"""
import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
WINDOW = "2026-12-10 18:00"
DISMISSED_WINDOW = "2026-12-08 18:00"


def lightning(sql: str) -> list:
    env = dict(line.strip().split("=", 1) for line in (ROOT / ".env").read_text().splitlines() if "=" in line)
    out = subprocess.run(["confluent", "lightning", "query", "--cluster", env["KAFKA_CLUSTER_ID"], "--environment", env["CONFLUENT_ENV_ID"],
                          "--sql", sql, "--max-rows", "100", "-o", "json"], capture_output=True, text=True, check=True)
    return json.loads(out.stdout or "[]")


def main() -> None:
    after = json.loads(Path(sys.argv[1]).read_text())
    ids = [r["asset_id"] for r in after]
    id_list = ", ".join(f"'{i}'" for i in ids)
    before = {r["asset_id"]: r for r in lightning(
        f"SELECT asset_id, action, evidence FROM fire_actions WHERE window_end = '{WINDOW}' AND asset_id IN ({id_list})")}
    decisions = lightning(f"SELECT * FROM operator_decisions WHERE asset_id IN ({id_list})")
    rows = [{
        "asset_id": r["asset_id"], "asset_name": r["asset_name"],
        "before": before.get(r["asset_id"], {}).get("action"), "before_evidence": before.get(r["asset_id"], {}).get("evidence"),
        "after": r["action"], "after_evidence": r["evidence"],
        "cites_operator_decision": any(w in r["evidence"].lower() for w in ("dismiss", "patrol found", "prior patrol")),
    } for r in after]
    proof = {
        "window_end_utc": WINDOW,
        "dismissed_window_utc": DISMISSED_WINDOW,
        "operator_decisions": decisions,
        "rows": rows,
        "summary": {
            "substations": len(rows),
            "patrols_before": sum(1 for r in rows if r["before"] in ("SEND PATROL", "ISOLATE REVIEW")),
            "patrols_after": sum(1 for r in rows if r["after"] in ("SEND PATROL", "ISOLATE REVIEW")),
            "cite_the_decision": sum(1 for r in rows if r["cites_operator_decision"]),
        },
    }
    out = ROOT / "docs" / "data" / "feedback_proof.json"
    out.write_text(json.dumps(proof, indent=1))
    print(f"wrote {out.relative_to(ROOT)}: {proof['summary']}")


if __name__ == "__main__":
    main()
