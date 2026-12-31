import sys
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "streaming"))

import rules  # noqa: E402

T0 = datetime(2026, 12, 16, 10, 0, 0)


def at(minutes):
    return T0 + timedelta(minutes=minutes)


def test_travel_flags_other_city_within_window():
    alerts, city, time = rules.find_travel(
        None, None, [("a", at(0), "Mumbai"), ("b", at(3), "Delhi")])
    assert [a["txn_id"] for a in alerts] == ["b"]
    assert alerts[0]["prev_city"] == "Mumbai"
    assert alerts[0]["gap_seconds"] == 180


def test_travel_ignores_other_city_after_window():
    alerts, city, _ = rules.find_travel("Mumbai", at(0), [("b", at(31), "Delhi")])
    assert alerts == []
    assert city == "Delhi"  # a plausible trip moves the user


def test_flagged_payment_does_not_move_location():
    # Home, fraud far away, then home again: only the fraud is flagged.
    alerts, city, time = rules.find_travel(None, None, [
        ("home1", at(0), "Mumbai"), ("fraud", at(2), "Kolkata"),
        ("home2", at(6), "Mumbai")])
    assert [a["txn_id"] for a in alerts] == ["fraud"]
    assert (city, time) == ("Mumbai", at(6))


def test_events_are_checked_in_time_order():
    alerts, _, _ = rules.find_travel(
        None, None, [("b", at(3), "Delhi"), ("a", at(0), "Mumbai")])
    assert [a["txn_id"] for a in alerts] == ["b"]


def test_late_event_does_not_move_state_back():
    _, city, time = rules.find_travel("Mumbai", at(10), [("old", at(5), "Mumbai")])
    assert (city, time) == ("Mumbai", at(10))


def test_spike_needs_history_and_size():
    assert rules.is_spike(5000, 500, 10)
    assert not rules.is_spike(5000, 500, 2)       # too little history
    assert not rules.is_spike(5000, None, None)   # unknown user
    assert not rules.is_spike(2000, 500, 10)      # only 4x
    assert not rules.is_spike(450, 50, 10)        # 9x, but a small amount


def test_scores_and_severity():
    assert rules.velocity_score(6) == 50
    assert rules.velocity_score(50) == 100
    assert rules.spike_score(5) == 50
    assert rules.spike_score(40) == 100
    assert rules.severity(95) == "HIGH"
    assert rules.severity(50) == "MEDIUM"
    assert rules.severity(10) == "LOW"
