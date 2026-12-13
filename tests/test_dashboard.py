"""The dashboard's join of Lightning rows: newest incident version, newest operator decision, sort order, counts."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "dashboard"))

import server  # noqa: E402


def action(asset, window, act, score=5):
    return {"asset_id": asset, "window_end": window, "action": act, "risk_score": score}


def test_latest_decision_wins_and_counts_agreement():
    actions = [action("a1", "2026-12-08 06:00", "SEND PATROL"), action("a2", "2026-12-08 06:00", "ISOLATE REVIEW")]
    decisions = [
        {"asset_id": "a1", "window_end": "2026-12-08 06:00", "decision": "CONFIRM", "reason": None, "decided_at": "2026-12-13T07:00:00+00:00"},
        {"asset_id": "a1", "window_end": "2026-12-08 06:00", "decision": "DISMISS", "reason": "Industrial heat", "decided_at": "2026-12-13T07:05:00+00:00"},
        {"asset_id": "a2", "window_end": "2026-12-08 06:00", "decision": "CONFIRM", "reason": None, "decided_at": "2026-12-13T07:01:00+00:00"},
    ]
    state = server.summarise(actions, [], [], decisions)
    by_asset = {a["asset_id"]: a for a in state["actions"]}
    assert by_asset["a1"]["decision"] == "DISMISS" and by_asset["a1"]["decision_reason"] == "Industrial heat"
    assert state["counts"]["reviewed"] == 2 and state["counts"]["confirmed"] == 1 and state["counts"]["agreement"] == 0.5


def test_new_decision_shows_at_once_in_the_cached_state():
    state = server.summarise([action("a1", "w1", "SEND PATROL"), action("a1", "w2", "SEND PATROL")], [], [], [])
    server.apply_decision(state, "a1", "w1", "DISMISS", "Industrial heat")
    by_window = {a["window_end"]: a for a in state["actions"]}
    assert by_window["w1"]["decision"] == "DISMISS" and by_window["w1"]["decision_reason"] == "Industrial heat"
    assert by_window["w2"]["decision"] is None
    assert state["counts"]["reviewed"] == 1 and state["counts"]["agreement"] == 0.0


def test_most_urgent_action_first_then_higher_score():
    actions = [action("w", "x", "WATCH", 9), action("p", "x", "SEND PATROL", 4), action("i", "x", "ISOLATE REVIEW", 6),
               action("p2", "x", "SEND PATROL", 7)]
    order = [a["asset_id"] for a in server.summarise(actions, [], [], [])["actions"]]
    assert order == ["i", "p2", "p", "w"]


def test_incident_keeps_only_its_newest_update_and_risk_counts():
    incidents = [
        {"incident_id": "rfs-1", "updated_at": "2026-12-13 04:25:00", "status": "Out of control"},
        {"incident_id": "rfs-1", "updated_at": "2026-12-13 06:25:00", "status": "Being controlled"},
        {"incident_id": "vic-2", "updated_at": "2026-12-12 09:31:00", "status": "Safe"},
    ]
    risk = [{"asset_id": "a", "likely_industrial": True}, {"asset_id": "a", "likely_industrial": False},
            {"asset_id": "b", "likely_industrial": False}]
    state = server.summarise([], risk, incidents, [])
    assert [i["status"] for i in state["incidents"]] == ["Being controlled", "Safe"]
    assert state["counts"]["assets_exposed"] == 2 and state["counts"]["industrial_windows"] == 1
    assert state["counts"]["agreement"] is None
