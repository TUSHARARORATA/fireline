#!/usr/bin/env python3
"""FireLine control-room dashboard.

Reads from Confluent Lightning Tables (through `confluent lightning query`, so it uses your own CLI login)
and writes operator decisions back to the `operator_decisions` topic, which the agent reads on its next run.

    uv run --python 3.12 --no-project --with 'confluent-kafka[avro,schemaregistry]' --with certifi \
        python dashboard/server.py              # then open http://127.0.0.1:8020
    ... python dashboard/server.py --snapshot   # write docs/data/state.json for the GitHub Pages copy
"""

import argparse
import json
import os
import subprocess
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PORT = 8020
CACHE_SECONDS = 30
RECENT_SECONDS = 600
_cache = {"at": 0.0, "data": None}
_lock = threading.Lock()
_build_lock = threading.Lock()
_recent = []  # (time, asset_id, window_end, decision, reason) made here, re-applied until Lightning has surely caught up
_producer = None


def load_env() -> None:
    env_file = ROOT / ".env"
    if env_file.exists():
        for line in env_file.read_text().splitlines():
            if "=" in line and not line.startswith("#"):
                key, value = line.split("=", 1)
                os.environ.setdefault(key.strip(), value.strip())


def lightning(sql: str, max_rows: int = 1000) -> list:
    """Run one read-only query on Lightning Tables and return its rows as a list of dicts."""
    cmd = ["confluent", "lightning", "query", "--cluster", os.environ["KAFKA_CLUSTER_ID"],
           "--environment", os.environ["CONFLUENT_ENV_ID"], "--sql", sql, "--max-rows", str(max_rows), "-o", "json"]
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=90)
    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip() or "lightning query failed")
    return json.loads(result.stdout or "[]")


_risk_cache = {"at": 0.0, "rows": []}


def risk_rows() -> list:
    """Lightning returns at most 1,000 rows and has no GROUP BY, so read asset_fire_risk one day at a time."""
    if time.time() - _risk_cache["at"] < 60:
        return _risk_cache["rows"]
    rows, day = [], datetime(2026, 12, 6, tzinfo=timezone.utc)
    end = datetime.now(timezone.utc)
    while day <= end:
        nxt = day.fromordinal(day.toordinal() + 1).replace(tzinfo=timezone.utc)
        rows += lightning(
            "SELECT asset_id, window_end, risk_score, likely_industrial FROM asset_fire_risk "
            f"WHERE window_end >= '{day:%Y-%m-%d}' AND window_end < '{nxt:%Y-%m-%d}'")
        day = nxt
    _risk_cache.update(at=time.time(), rows=rows)
    return rows


ACTION_ORDER = {"ISOLATE REVIEW": 0, "SEND PATROL": 1, "WATCH": 2, "NO ACTION": 3}


def build_state() -> dict:
    actions = lightning(
        "SELECT asset_id, asset_name, operator, voltage_kv, asset_lat, asset_lon, window_end, risk_score, "
        "hotspot_count, nearest_km, downwind_count, max_frp_mw, wind_speed_kmh, wind_gust_kmh, wind_from_deg, "
        "humidity_pct, temperature_c, likely_industrial, action, agent_action, confidence, agency_match, evidence, next_check "
        "FROM fire_actions")
    risk = risk_rows()
    incidents = lightning(
        "SELECT incident_id, agency, title, fire_type, alert_level, status, size_ha, latitude, longitude, "
        "reported_at, updated_at FROM agency_incidents")
    decisions = lightning("SELECT asset_id, window_end, decision, reason, operator, decided_at FROM operator_decisions")
    return summarise(actions, risk, incidents, decisions)


def summarise(actions: list, risk: list, incidents: list, decisions: list) -> dict:
    """Pure: join the Lightning rows into what the page shows (tested in tests/test_dashboard.py)."""
    latest_incident = {}
    for row in incidents:  # the feed re-sends an incident each time the agency updates it
        if row["incident_id"] not in latest_incident or str(row["updated_at"]) > str(latest_incident[row["incident_id"]]["updated_at"]):
            latest_incident[row["incident_id"]] = row
    latest_decision = {}
    for row in sorted(decisions, key=lambda d: str(d["decided_at"])):
        latest_decision[(row["asset_id"], row["window_end"])] = row
    for a in actions:
        d = latest_decision.get((a["asset_id"], a["window_end"]))
        a["decision"] = d["decision"] if d else None
        a["decision_reason"] = d["reason"] if d else None
    actions.sort(key=lambda a: (ACTION_ORDER.get(a.get("action") or "", 9), -(a.get("risk_score") or 0),
                                str(a.get("window_end"))), reverse=False)
    by_action = {}
    for a in actions:
        by_action[a.get("action") or "NO ANSWER"] = by_action.get(a.get("action") or "NO ANSWER", 0) + 1
    reviewed = [a for a in actions if a["decision"]]
    confirmed = sum(1 for a in reviewed if a["decision"] == "CONFIRM")
    return {
        "updated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "counts": {
            "risk_windows": len(risk),
            "assets_exposed": len({r["asset_id"] for r in risk}),
            "industrial_windows": sum(1 for r in risk if r.get("likely_industrial")),
            "agent_runs": len(actions),
            "by_action": by_action,
            "incidents": len(latest_incident),
            "reviewed": len(reviewed),
            "confirmed": confirmed,
            "agreement": round(confirmed / len(reviewed), 2) if reviewed else None,
        },
        "actions": actions,
        "incidents": sorted(latest_incident.values(), key=lambda i: str(i["updated_at"]), reverse=True),
    }


def cached_state() -> dict:
    """Rebuilding from Lightning takes tens of seconds, so readers get the last state while one thread rebuilds."""
    if _cache["data"] is not None and (time.time() - _cache["at"] < CACHE_SECONDS or _build_lock.locked()):
        return _cache["data"]
    with _build_lock:
        if _cache["data"] is not None and time.time() - _cache["at"] < CACHE_SECONDS:
            return _cache["data"]
        data = build_state()
        with _lock:
            for _, *decision in _recent:
                apply_decision(data, *decision)
            _cache.update(data=data, at=time.time())
    return _cache["data"]


def get_producer():
    """Create the Kafka producer once, using the Avro schema that Flink registered for the topic."""
    global _producer
    if _producer is None:
        from confluent_kafka import SerializingProducer
        from confluent_kafka.schema_registry import SchemaRegistryClient
        from confluent_kafka.schema_registry.avro import AvroSerializer

        sr = SchemaRegistryClient({
            "url": os.environ["SCHEMA_REGISTRY_URL"],
            "basic.auth.user.info": f"{os.environ['SCHEMA_REGISTRY_API_KEY']}:{os.environ['SCHEMA_REGISTRY_API_SECRET']}",
        })
        schema_str = sr.get_latest_version("operator_decisions-value").schema.schema_str
        _producer = SerializingProducer({
            "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"].replace("SASL_SSL://", ""),
            "security.protocol": "SASL_SSL",
            "sasl.mechanisms": "PLAIN",
            "sasl.username": os.environ["KAFKA_API_KEY"],
            "sasl.password": os.environ["KAFKA_API_SECRET"],
            "value.serializer": AvroSerializer(sr, schema_str, conf={"auto.register.schemas": False}),
        })
    return _producer


def record_decision(asset_id: str, window_end: str, decision: str, reason: str, operator: str) -> None:
    producer = get_producer()
    producer.produce(topic="operator_decisions", value={
        "asset_id": asset_id, "window_end": window_end, "decision": decision,
        "reason": reason or None, "operator": operator,
        "decided_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    })
    producer.flush(15)
    with _lock:
        now = time.time()
        _recent[:] = [r for r in _recent if now - r[0] < RECENT_SECONDS]
        _recent.append((now, asset_id, window_end, decision, reason))
        if _cache["data"]:
            apply_decision(_cache["data"], asset_id, window_end, decision, reason)


def apply_decision(state: dict, asset_id: str, window_end: str, decision: str, reason: str) -> None:
    """Show a decision at once; rebuilding the state from Lightning takes far longer than the page's refresh."""
    for a in state["actions"]:
        if a["asset_id"] == asset_id and a["window_end"] == window_end:
            a["decision"], a["decision_reason"] = decision, reason or None
    reviewed = [a for a in state["actions"] if a["decision"]]
    confirmed = sum(1 for a in reviewed if a["decision"] == "CONFIRM")
    state["counts"].update(reviewed=len(reviewed), confirmed=confirmed,
                           agreement=round(confirmed / len(reviewed), 2) if reviewed else None)


PAGE_PATH = ROOT / "docs" / "index.html"


class Handler(BaseHTTPRequestHandler):
    def _send(self, status: int, body: bytes, content_type: str) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):  # noqa: N802
        if self.path in ("/", "/index.html"):
            self._send(200, PAGE_PATH.read_bytes(), "text/html; charset=utf-8")
        elif self.path.startswith("/api/state"):
            try:
                self._send(200, json.dumps(cached_state(), default=str).encode(), "application/json")
            except Exception as exc:
                self._send(500, json.dumps({"error": str(exc)}).encode(), "application/json")
        elif self.path.startswith("/data/") or self.path.startswith("/img/"):
            target = (ROOT / "docs" / self.path.lstrip("/").split("?")[0]).resolve()
            if target.is_file() and (ROOT / "docs") in target.parents:
                kind = "application/json" if target.suffix == ".json" else "image/png"
                self._send(200, target.read_bytes(), kind)
            else:
                self._send(404, b"not found", "text/plain")
        else:
            self._send(404, b"not found", "text/plain")

    def do_POST(self):  # noqa: N802
        if self.path != "/api/decide":
            self._send(404, b"not found", "text/plain")
            return
        payload = json.loads(self.rfile.read(int(self.headers.get("Content-Length", "0"))) or b"{}")
        asset_id = str(payload.get("asset_id", "")).strip()
        window_end = str(payload.get("window_end", "")).strip()
        decision = str(payload.get("decision", "")).upper()
        reason = str(payload.get("reason", "")).strip()[:200]
        operator = str(payload.get("operator", "control room")).strip()[:40] or "control room"
        if not asset_id or not window_end or decision not in ("CONFIRM", "DISMISS"):
            self._send(400, b'{"error":"asset_id, window_end and decision (CONFIRM or DISMISS) are required"}',
                       "application/json")
            return
        try:
            record_decision(asset_id, window_end, decision, reason, operator)
            self._send(200, b'{"ok":true}', "application/json")
        except Exception as exc:
            self._send(500, json.dumps({"error": str(exc)}).encode(), "application/json")

    def log_message(self, fmt, *args):
        return


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot", action="store_true", help="write docs/data/state.json and exit")
    args = parser.parse_args()
    load_env()
    if args.snapshot:
        state = build_state()
        state["snapshot"] = True
        out = ROOT / "docs" / "data" / "state.json"
        out.write_text(json.dumps(state, default=str, indent=1))
        print(f"wrote {out} ({state['counts']})")
        return
    print(f"FireLine dashboard: http://127.0.0.1:{PORT}")
    ThreadingHTTPServer(("127.0.0.1", PORT), Handler).serve_forever()


if __name__ == "__main__":
    main()
