"""Each fraud rule on small hand-made data."""
import json
from datetime import timedelta

import pytest

pytest.importorskip("pyspark")

from conftest import T0, txn  # noqa: E402
from streaming.rules import (ALERT_COLUMNS, collapse_velocity, detect_travel,  # noqa: E402
                             parse_transactions, spike_alerts, travel_to_alerts,
                             velocity_alerts)


# ---------------------------------------------------------------- parsing
def test_parse_drops_bad_messages(spark):
    good = {"txn_id": "a", "user_id": "U1", "amount": 10.5, "payee_id": "P1", "city": "Pune",
            "timestamp": "2026-01-01T12:00:00.250+00:00", "device_id": "D1", "channel": "UPI",
            "is_fraud_injected": False, "fraud_type": None}
    msgs = [good, {**good, "txn_id": "neg", "amount": -1}, {**good, "txn_id": "ch", "channel": "cash"},
            {**good, "txn_id": "ts", "timestamp": "not a time"}]
    raw = spark.createDataFrame([(json.dumps(m),) for m in msgs] + [("{broken",)], "value string")
    rows = parse_transactions(raw).collect()
    assert [r.txn_id for r in rows] == ["a"]
    assert rows[0].event_time == T0 + timedelta(milliseconds=250)


# ---------------------------------------------------------------- Rule 1
class TestVelocity:
    def test_six_payments_in_a_minute_alerts(self, make_txns):
        df = make_txns([txn(f"t{i}", seconds=i * 8) for i in range(6)])     # 6 in 40 s
        alerts = velocity_alerts(df).collect()
        assert alerts and {a.rule for a in alerts} == {"VELOCITY"}
        top = max(alerts, key=lambda a: json.loads(a.details)["txn_count"])
        assert json.loads(top.details)["txn_count"] == 6
        assert top.txn_id == "t5"                       # the payment that tipped it over
        assert top.severity == "MEDIUM" and top.risk_score == pytest.approx(0.6)

    def test_five_payments_is_not_enough(self, make_txns):
        assert velocity_alerts(make_txns([txn(f"t{i}", seconds=i * 5) for i in range(5)])).count() == 0

    def test_six_payments_spread_over_three_minutes_is_fine(self, make_txns):
        assert velocity_alerts(make_txns([txn(f"t{i}", seconds=i * 35) for i in range(6)])).count() == 0

    def test_counts_per_user_not_globally(self, make_txns):
        rows = [txn(f"a{i}", user_id="A", seconds=i * 5) for i in range(3)] + \
               [txn(f"b{i}", user_id="B", seconds=i * 5) for i in range(3)]
        assert velocity_alerts(make_txns(rows)).count() == 0

    def test_does_not_read_the_answer_key(self, make_txns):
        rows = [txn(f"t{i}", seconds=i, is_fraud_injected=True, fraud_type="burst") for i in range(5)]
        assert velocity_alerts(make_txns(rows)).count() == 0

    def test_alert_shape(self, make_txns):
        a = velocity_alerts(make_txns([txn(f"t{i}", seconds=i) for i in range(9)]))
        assert a.columns == ALERT_COLUMNS
        row = a.first()
        assert row.alert_key.startswith("VELOCITY:U1:")
        assert row.window_end - row.window_start == timedelta(minutes=1)
        assert row.severity == "HIGH"                   # 9 payments: risk 0.9

    def test_one_burst_collapses_to_one_alert(self, make_txns):
        alerts = [r.asDict() for r in
                  velocity_alerts(make_txns([txn(f"t{i}", seconds=i * 5) for i in range(8)])).collect()]
        assert len(alerts) > 1                          # overlapping sliding windows
        kept = collapse_velocity(alerts)
        assert len(kept) == 1
        assert kept[0]["window_start"] == min(a["window_start"] for a in alerts)

    def test_collapse_keeps_separate_bursts_and_users(self):
        def w(user, start_s):
            return {"user_id": user, "window_start": T0 + timedelta(seconds=start_s),
                    "window_end": T0 + timedelta(seconds=start_s + 60)}
        kept = collapse_velocity([w("A", 0), w("A", 10), w("A", 300), w("B", 10)])
        assert [(k["user_id"], (k["window_start"] - T0).seconds) for k in kept] == \
               [("A", 0), ("A", 300), ("B", 10)]


# ---------------------------------------------------------------- Rule 2
class TestAmountSpike:
    @pytest.fixture
    def profiles(self, spark):
        return spark.createDataFrame(
            [("U1", 20, 520.0, 500.0, 1900.0), ("U2", 20, 5200.0, 5000.0, 19000.0),
             ("NEW", 2, 100.0, 100.0, 120.0)],
            "user_id string, txn_count int, avg_amount double, median_amount double, max_amount double")

    def test_spike_is_flagged(self, make_txns, profiles):
        # U1: more than 10 x median 500 = 5000
        df = make_txns([txn("small", amount=600), txn("big", amount=26000), txn("almost", amount=4900)])
        hits = {r.txn_id: r for r in spike_alerts(df, profiles).collect()}
        assert set(hits) == {"big"}
        assert json.loads(hits["big"].details)["ratio"] == pytest.approx(52.0)
        assert hits["big"].rule == "AMOUNT_SPIKE" and hits["big"].severity == "HIGH"

    def test_exactly_ten_times_is_not_enough(self, make_txns, profiles):
        df = make_txns([txn("at", amount=5000), txn("over", amount=5000.01)])
        assert [r.txn_id for r in spike_alerts(df, profiles).collect()] == ["over"]

    def test_uses_each_users_own_profile(self, make_txns, profiles):
        df = make_txns([txn("u1", user_id="U1", amount=8000), txn("u2", user_id="U2", amount=8000)])
        assert [r.txn_id for r in spike_alerts(df, profiles).collect()] == ["u1"]

    def test_needs_enough_history(self, make_txns, profiles):
        assert spike_alerts(make_txns([txn("x", user_id="NEW", amount=1e6)]), profiles).count() == 0

    def test_unknown_user_is_ignored(self, make_txns, profiles):
        assert spike_alerts(make_txns([txn("x", user_id="NOPE", amount=1e6)]), profiles).count() == 0

    def test_does_not_read_the_answer_key(self, make_txns, profiles):
        df = make_txns([txn("x", amount=100, is_fraud_injected=True, fraud_type="spike")])
        assert spike_alerts(df, profiles).count() == 0


# ---------------------------------------------------------------- Rule 3
def ev(txn_id, minutes, city):
    return {"txn_id": txn_id, "ts": T0.timestamp() + minutes * 60, "city": city}


class TestImpossibleTravel:
    def test_mumbai_to_delhi_in_five_minutes(self):
        alerts, state = detect_travel([ev("a", 0, "Mumbai"), ev("b", 5, "Delhi")], None)
        assert [a["txn_id"] for a in alerts] == ["b"]
        assert alerts[0]["from_city"] == "Mumbai" and alerts[0]["km"] > 1000
        assert alerts[0]["speed_kmh"] > 10000
        assert state["city"] == "Mumbai" and state["pending_city"] == "Delhi"

    def test_slow_enough_travel_is_fine(self):
        # Mumbai -> Pune, about 120 km in 3 hours
        alerts, state = detect_travel([ev("a", 0, "Mumbai"), ev("b", 180, "Pune")], None)
        assert alerts == [] and state["city"] == "Pune"

    def test_a_flight_is_fine(self):
        # Delhi -> Bengaluru, about 1,740 km in 3 hours (580 km/h)
        alerts, _ = detect_travel([ev("a", 0, "Delhi"), ev("b", 180, "Bengaluru")], None)
        assert alerts == []

    def test_same_city_never_alerts(self):
        alerts, _ = detect_travel([ev(str(i), i * 0.1, "Chennai") for i in range(20)], None)
        assert alerts == []

    def test_return_home_after_fraud_is_not_flagged(self):
        evs = [ev("home1", 0, "Mumbai"), ev("fraud", 2, "Kolkata"), ev("home2", 4, "Mumbai")]
        alerts, _ = detect_travel(evs, None)
        assert [a["txn_id"] for a in alerts] == ["fraud"]

    def test_second_payment_in_new_city_is_accepted(self):
        evs = [ev("a", 0, "Mumbai"), ev("b", 2, "Delhi"), ev("c", 4, "Delhi"), ev("d", 6, "Delhi")]
        alerts, state = detect_travel(evs, None)
        assert [a["txn_id"] for a in alerts] == ["b"]
        assert state == {"city": "Delhi", "ts": evs[3]["ts"], "pending_city": None}

    def test_state_carries_across_micro_batches(self):
        _, state = detect_travel([ev("a", 0, "Bengaluru")], None)
        alerts, _ = detect_travel([ev("b", 10, "Guwahati")], state)
        assert [a["txn_id"] for a in alerts] == ["b"]

    def test_out_of_order_events_within_a_batch_are_sorted(self):
        alerts, _ = detect_travel([ev("b", 5, "Delhi"), ev("a", 0, "Mumbai")], None)
        assert [a["txn_id"] for a in alerts] == ["b"]

    def test_unknown_city_is_skipped(self):
        alerts, state = detect_travel([ev("a", 0, "Mumbai"), ev("b", 1, "Atlantis")], None)
        assert alerts == [] and state["city"] == "Mumbai"

    def test_same_instant_in_two_cities_alerts(self):
        alerts, _ = detect_travel([ev("a", 0, "Mumbai"), ev("b", 0, "Delhi")], None)
        assert [a["txn_id"] for a in alerts] == ["b"]        # and no division by zero

    def test_alert_shape(self, spark):
        raw = spark.createDataFrame(
            [("b", "U1", "Delhi", T0, "Mumbai", 1150.0, 5.0, 13800.0, 1.0)],
            "txn_id string, user_id string, city string, event_time timestamp, from_city string,"
            " km double, minutes double, speed_kmh double, risk_score double")
        a = travel_to_alerts(raw)
        assert a.columns == ALERT_COLUMNS
        row = a.first()
        assert (row.alert_key, row.severity) == ("IMPOSSIBLE_TRAVEL:b", "HIGH")
        assert json.loads(row.details)["to_city"] == "Delhi"
