#!/usr/bin/env python3
"""Write docs/data/results.json: the numbers the README, the deck and the video quote.

    python3 dashboard/server.py --snapshot   # first: docs/data/state.json from Lightning Tables
    python3 scripts/make_results.py

Inputs: docs/data/state.json (the real run) and feeds/cache/ (the hotspots and incidents the feed sent).
The satellite-versus-agency timing check is reported as measured, including when the agency was first.
"""

import json
import math
from datetime import datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "docs" / "data"
CACHE = ROOT / "feeds" / "cache"


def km(a_lat, a_lon, b_lat, b_lon):
    p = math.pi / 180
    x = (math.sin((b_lat - a_lat) * p / 2) ** 2
         + math.cos(a_lat * p) * math.cos(b_lat * p) * math.sin((b_lon - a_lon) * p / 2) ** 2)
    return 12742 * math.asin(math.sqrt(x))


def timing_check(hotspots: list, incidents: list, radius_km: float = 3.0) -> dict:
    """For each VIC fire with a first-report time inside the hotspot period: who saw it first?"""
    times = [datetime.fromisoformat(h["detected_at"]) for h in hotspots]
    start, end = min(times), max(times)
    rows = []
    for inc in incidents:
        if not inc.get("reported_at") or inc.get("fire_type") not in ("Bushfire", "Grass Fire", "Scrub Fire", "Bush Fire"):
            continue
        reported = datetime.fromisoformat(inc["reported_at"])
        if not (start <= reported <= end):
            continue
        near = [t for h, t in zip(hotspots, times)
                if km(inc["latitude"], inc["longitude"], h["latitude"], h["longitude"]) <= radius_km
                and reported - timedelta(days=2) <= t <= reported + timedelta(days=2)]
        first = min(near) if near else None
        rows.append({"incident": inc["title"], "agency": inc["agency"], "reported_at": inc["reported_at"],
                     "first_hotspot": first.isoformat() if first else None,
                     "satellite_minus_agency_min": round((first - reported).total_seconds() / 60) if first else None})
    seen = [r for r in rows if r["first_hotspot"]]
    return {
        "radius_km": radius_km,
        "fires_checked": len(rows),
        "fires_with_a_hotspot": len(seen),
        "satellite_first": sum(1 for r in seen if r["satellite_minus_agency_min"] < 0),
        "agency_first": sum(1 for r in seen if r["satellite_minus_agency_min"] >= 0),
        "rows": rows,
    }


def main() -> None:
    state = json.loads((DATA / "state.json").read_text())
    hotspots = json.loads((CACHE / "hotspots_7d.json").read_text())
    incidents = json.loads((CACHE / "incidents.json").read_text())
    assets = json.loads((CACHE / "substations.json").read_text())["elements"]
    actions = state["actions"]
    c = state["counts"]
    acting = [a for a in actions if a["action"] in ("ISOLATE REVIEW", "SEND PATROL")]
    results = {
        "generated_from": "docs/data/state.json (Lightning Tables snapshot) + feeds/cache (what the feed sent)",
        "snapshot_at": state["updated_at"],
        "inputs": {
            "substations_watched": len(assets),
            "hotspots_7d": len(hotspots),
            "hotspot_period_utc": [min(h["detected_at"] for h in hotspots), max(h["detected_at"] for h in hotspots)],
            "agency_incidents": c["incidents"],
        },
        "flink": {
            "substation_windows_scored": c["risk_windows"],
            "substations_with_heat_within_10km": c["assets_exposed"],
            "windows_recognised_as_industrial_heat": c["industrial_windows"],
            "industrial_share": round(c["industrial_windows"] / c["risk_windows"], 3) if c["risk_windows"] else None,
        },
        "agent": {
            "recommendations": len(actions),
            "by_action": c["by_action"],
            "isolate_or_patrol": len(acting),
            "isolate_or_patrol_with_no_official_incident_nearby": sum(1 for a in acting if (a.get("agency_match") or "NONE").upper().startswith("NONE")),
            "guardrail_downgrades": sum(1 for a in actions if a.get("agent_action") and a["agent_action"] != a["action"]),
        },
        "operator": {"reviewed": c["reviewed"], "confirmed": c["confirmed"]},
        "feedback_loop": (json.loads((DATA / "feedback_proof.json").read_text())["summary"]
                          if (DATA / "feedback_proof.json").exists() else None),
        "timing_check_vic": timing_check(hotspots, incidents),
    }
    (DATA / "results.json").write_text(json.dumps(results, indent=1))
    print(json.dumps({k: v for k, v in results.items() if k != "timing_check_vic"}, indent=1))
    t = results["timing_check_vic"]
    print(f"timing: {t['fires_checked']} VIC fires checked, {t['fires_with_a_hotspot']} had a hotspot, "
          f"satellite first {t['satellite_first']}, agency first {t['agency_first']}")


if __name__ == "__main__":
    main()
