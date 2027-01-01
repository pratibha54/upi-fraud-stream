"""Dashboard queries on a small hand-made data set with known answers.

They need Postgres (skipped if it is not reachable), and run in a temporary
schema that is dropped afterwards, so the real tables are never touched.
"""
import json
import os
import uuid

import pytest

psycopg2 = pytest.importorskip("psycopg2")

from dashboard import queries as Q  # noqa: E402
from streaming.profiles import PG  # noqa: E402

INIT_SQL = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                        "storage", "init.sql")


@pytest.fixture
def cur():
    try:
        conn = psycopg2.connect(connect_timeout=3, **PG)
    except psycopg2.OperationalError as exc:
        pytest.skip(f"Postgres not reachable: {exc}")
    schema = "test_" + uuid.uuid4().hex[:12]
    try:
        # One transaction, never committed: now() stays fixed and nothing is left behind.
        with conn.cursor() as c:
            c.execute(f"CREATE SCHEMA {schema}")
            c.execute(f"SET LOCAL search_path TO {schema}")
            with open(INIT_SQL, encoding="utf-8") as f:
                c.execute(f.read())
            yield c
    finally:
        conn.rollback()
        conn.close()


def pay(cur, txn_id, ago, user="U1", city="Mumbai", fraud=None, amount=100):
    cur.execute("INSERT INTO transactions (txn_id, user_id, amount, payee_id, city, event_time,"
                " device_id, channel, is_fraud_injected, fraud_type) VALUES (%s, %s, %s, 'P1', %s,"
                " now() - make_interval(secs => %s), 'D1', 'UPI', %s, %s)",
                (txn_id, user, amount, city, ago, fraud is not None, fraud))


def alert(cur, rule, txn_id, ago, latency, user="U1", window=None, details=None):
    start, end = window or (None, None)
    cur.execute("INSERT INTO alerts (alert_key, txn_id, user_id, rule, severity, risk_score, details,"
                " event_time, window_start, window_end, created_at) VALUES (%s, %s, %s, %s, 'HIGH', 0.9,"
                " %s, now() - make_interval(secs => %s), now() - make_interval(secs => %s),"
                " now() - make_interval(secs => %s), now() - make_interval(secs => %s))",
                (f"{rule}:{txn_id}", txn_id, user, rule, json.dumps(details or {}), ago,
                 start, end, ago - latency))


@pytest.fixture
def scenario(cur):
    pay(cur, "ok1", 400, user="U9", city="Pune")
    # One burst of 6 payments, all in one alerted window: 1 case, caught.
    for i in range(6):
        pay(cur, f"b{i}", 300 - i, user="U1", fraud="burst")
    alert(cur, "VELOCITY", "b5", 295, 4, user="U1", window=(310, 250))
    # Two spikes, one caught; plus a false alarm on a normal payment.
    pay(cur, "s1", 200, user="U2", city="Delhi", fraud="spike", amount=90000)
    alert(cur, "AMOUNT_SPIKE", "s1", 200, 2, user="U2")
    pay(cur, "s2", 180, user="U3", fraud="spike")
    alert(cur, "AMOUNT_SPIKE", "ok1", 400, 6, user="U9")
    # Impossible travel, missed.
    pay(cur, "t1", 100, user="U4", city="Kochi", fraud="impossible_travel")
    return cur


def test_quality(scenario):
    q = Q.quality(scenario, 60)
    by = {r["rule"]: r for r in q["rules"]}
    assert (by["VELOCITY"]["precision"], by["VELOCITY"]["recall"]) == (1, 1)
    assert by["VELOCITY"]["cases"] == 1                  # six payments, one burst
    assert (by["AMOUNT_SPIKE"]["precision"], by["AMOUNT_SPIKE"]["recall"]) == (0.5, 0.5)
    assert (by["IMPOSSIBLE_TRAVEL"]["precision"], by["IMPOSSIBLE_TRAVEL"]["recall"]) == (None, 0)
    o = q["overall"]
    assert (o["true_alerts"], o["alerts"], o["caught"], o["cases"]) == (2, 3, 2, 4)
    assert o["precision"] == pytest.approx(2 / 3) and o["recall"] == 0.5
    assert o["avg_s"] == pytest.approx(4) and 4 < o["p95_s"] <= 6


def test_model_is_scored_on_all_fraud_but_kept_out_of_the_overall(scenario):
    before = Q.quality(scenario, 60)["overall"]
    alert(scenario, "ML_ANOMALY", "b3", 297, 3)                  # one payment of the burst
    alert(scenario, "ML_ANOMALY", "t1", 100, 3, user="U4")       # the travel the rule missed
    alert(scenario, "ML_ANOMALY", "ok1", 400, 3, user="U9")      # a false alarm
    q = Q.quality(scenario, 60)
    ml = next(r for r in q["rules"] if r["rule"] == "ML_ANOMALY")
    assert (ml["true_alerts"], ml["alerts"], ml["caught"], ml["cases"]) == (2, 3, 2, 4)
    assert q["overall"] == before


def test_counts_by_rule_and_city(scenario):
    assert {r["rule"]: r["alerts"] for r in Q.alerts_by_rule(scenario, 60)} == {
        "VELOCITY": 1, "AMOUNT_SPIKE": 2, "IMPOSSIBLE_TRAVEL": 0, "ML_ANOMALY": 0}
    assert {r["city"]: r["alerts"] for r in Q.alerts_by_city(scenario, 60)} == {
        "Mumbai": 1, "Delhi": 1, "Pune": 1}


def test_period_leaves_out_older_alerts(scenario):
    assert sum(r["alerts"] for r in Q.alerts_by_rule(scenario, 5)) == 2     # ok1 was 400 s ago


def test_alert_before_its_transaction(cur):
    alert(cur, "AMOUNT_SPIKE", "not-stored-yet", 5, 1)
    assert Q.alerts_by_city(cur, 60) == [{"city": "Unknown", "alerts": 1}]
    assert Q.alert_feed(cur)[0]["amount"] is None


def test_feed_is_newest_first(scenario):
    feed = Q.alert_feed(scenario, limit=2)
    assert [f["user_id"] for f in feed] == ["U2", "U1"]
    assert feed[0]["latency_s"] == pytest.approx(2)


def test_tps_counts_and_shows_gaps_as_zero(scenario):
    series = Q.tps_series(scenario, minutes=10)
    assert len(series) == 60
    assert sum(r["tps"] for r in series) * Q.BUCKET_S == pytest.approx(10)
    assert any(r["tps"] == 0 for r in series)


def test_empty_tables(cur):
    q = Q.quality(cur, 60)
    assert q["overall"]["precision"] is None and q["overall"]["recall"] is None
    assert q["overall"]["avg_s"] is None
    assert Q.last_payment_age(cur) is None
    assert Q.alert_feed(cur) == [] and Q.alerts_by_city(cur, 60) == []
    assert all(r["tps"] == 0 for r in Q.tps_series(cur))


def test_explain():
    assert Q.explain("IMPOSSIBLE_TRAVEL", {"from_city": "Pune", "to_city": "Patna", "km": 1375.2,
                                           "minutes": 2.5}) == "Pune to Patna, 1,375 km in 2.5 min"
    assert Q.explain("AMOUNT_SPIKE", {"ratio": 42.3, "median_amount": 600.0}) == "42x the usual ₹600"
    assert Q.explain("ML_ANOMALY", {"ratio": 3.2, "km_from_usual": 1150, "payments_last_min": 1,
                                    "new_device": True, "new_payee": False}
                     ) == "3.2x the usual amount, 1,150 km from the usual city, new device"
    assert Q.explain("VELOCITY", {}) == "{}"             # unexpected details still show
