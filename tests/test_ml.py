"""The Isolation Forest: features, alerts and the comparison with the rules."""
import json
import os
import uuid
from datetime import datetime, timedelta, timezone

import pytest

pytest.importorskip("sklearn")
psycopg2 = pytest.importorskip("psycopg2")

from ml import model as M  # noqa: E402
from ml.features import fetch, matrix  # noqa: E402
from ml.train import compare, fraud_cases, train  # noqa: E402
from scripts.load_test import keeps_up  # noqa: E402
from streaming.profiles import PG  # noqa: E402

NOW = datetime(2026, 1, 1, 12, tzinfo=timezone.utc)
INIT_SQL = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                        "storage", "init.sql")


def row(txn_id, seconds=0, user="U1", amount=100.0, city="Mumbai", device=0.9, payee=0.2, recent=1):
    return {"txn_id": txn_id, "user_id": user, "event_time": NOW + timedelta(seconds=seconds),
            "amount": amount, "city": city, "median_amount": 100.0, "usual_city": "Mumbai",
            "device_share": device, "payee_share": payee, "payments_last_min": recent}


@pytest.fixture(scope="module")
def trained():
    normal = [row(f"n{i}", amount=60 + i % 80, device=0.8 + (i % 20) / 100, payee=(i % 5) / 10)
              for i in range(600)]
    # Real history has some fraud in it, unlabelled. Without any, features that never
    # change (city, payments in the last minute) would give the trees nothing to split on.
    odd = [row(f"f{i}", amount=1500 + 200 * i, city="Delhi", device=0, payee=0, recent=1 + i)
           for i in range(8)]
    return train(normal + odd, contamination=0.015)


def test_flags_odd_payments_and_not_normal_ones(trained):
    rows = [row("normal"), row("odd", amount=3000, city="Delhi", device=0, payee=0, recent=6)]
    alerts = M.anomalies(trained, rows)
    assert [a["txn_id"] for a in alerts] == ["odd"]
    a = alerts[0]
    assert a["alert_key"] == "ML_ANOMALY:odd" and 0.5 <= a["risk_score"] <= 1
    d = json.loads(a["details"])
    assert d["ratio"] == 30 and d["km_from_usual"] > 1000 and d["new_device"] and d["new_payee"]


def test_no_rows_no_alerts(trained):
    assert M.anomalies(trained, []) == []


def test_save_and_load(trained, tmp_path):
    path = str(tmp_path / "m" / "iforest.joblib")
    assert M.load(path) is None                     # not trained yet: the rules run alone
    M.save(trained, path)
    rows = [row("a"), row("b", amount=5000)]
    assert list(M.load(path).decision_function(matrix(rows))) == \
        list(trained.decision_function(matrix(rows)))


def test_one_burst_is_one_case():
    rows = [row("b1", 0), row("b2", 10), row("s", 20, user="U2"), row("b3", 5000)]
    fraud = {"b1": "burst", "b2": "burst", "s": "spike", "b3": "burst"}
    assert fraud_cases(rows, fraud) == [("burst", {"b1", "b2"}), ("spike", {"s"}), ("burst", {"b3"})]
    text = compare(rows + [row("ok", 6000)], fraud, {"Rules": {"b2", "ok"}})
    assert "| Precision (flagged payments that were fraud) | 50.0% (1 of 2) |" in text
    assert "| Caught: All fraud cases | 33.3% (1 of 3) |" in text


def test_keeps_up():
    assert keeps_up(100, 100, 3, 2)
    assert not keeps_up(100, 99, 3, 2) and not keeps_up(100, 100, 30, 2) and not keeps_up(0, 0, 0, 0)


@pytest.fixture
def conn():
    try:
        c = psycopg2.connect(connect_timeout=3, **PG)
    except psycopg2.OperationalError as exc:
        pytest.skip(f"Postgres not reachable: {exc}")
    # One transaction in a temporary schema, never committed.
    try:
        with c.cursor() as cur:
            schema = "test_" + uuid.uuid4().hex[:12]
            cur.execute(f"CREATE SCHEMA {schema}; SET LOCAL search_path TO {schema}")
            with open(INIT_SQL, encoding="utf-8") as f:
                cur.execute(f.read())
        yield c
    finally:
        c.rollback()
        c.close()


def test_features_use_only_the_users_earlier_payments(conn):
    def pay(cur, txn_id, seconds, amount=100, user="U1", city="Mumbai", device="D1", payee="P1"):
        cur.execute("INSERT INTO transactions (txn_id, user_id, amount, payee_id, city, event_time,"
                    " device_id, channel) VALUES (%s, %s, %s, %s, %s, %s, %s, 'UPI')",
                    (txn_id, user, amount, payee, city, NOW + timedelta(seconds=seconds), device))
    with conn.cursor() as cur:
        for i in range(5):
            pay(cur, f"h{i}", i * 600)
        pay(cur, "x", 2430, amount=900, city="Delhi", device="D9")      # 30 s after h4
        pay(cur, "later", 9000, amount=99999)
        pay(cur, "other", 2420, user="U2")
        got = fetch(cur, ["x", "h3", "other"])
        assert [r["txn_id"] for r in got] == ["x"]          # the others have too little history
        r = got[0]
        assert (r["median_amount"], r["usual_city"], r["device_share"], r["payee_share"],
                r["payments_last_min"]) == (100, "Mumbai", 0, 1, 2)
        assert {r["txn_id"] for r in fetch(cur)} == {"x", "later"}


def test_old_database_accepts_the_model_after_the_upgrade(conn):
    insert = ("INSERT INTO alerts (alert_key, user_id, rule, severity, risk_score, event_time)"
              " VALUES ('k', 'U1', 'ML_ANOMALY', 'HIGH', 0.9, now())")
    with conn.cursor() as cur:
        cur.execute("ALTER TABLE alerts DROP CONSTRAINT alerts_rule_check;"
                    "ALTER TABLE alerts ADD CONSTRAINT alerts_rule_check CHECK (rule IN ('VELOCITY'));"
                    "SAVEPOINT s")
        with pytest.raises(psycopg2.errors.CheckViolation):
            cur.execute(insert)
        cur.execute("ROLLBACK TO s")
        cur.execute(M.ALLOW_RULE_SQL)
        cur.execute(insert)


def test_profiles_are_loaded_only_for_the_users_asked_for(conn, monkeypatch):
    from streaming import profiles

    class Shared:                      # refresh() and load() must stay in the test's transaction
        def __enter__(self): return self
        def __exit__(self, *exc): return False
        def close(self): pass
        def cursor(self): return conn.cursor()
    monkeypatch.setattr(profiles, "connect", Shared)
    with conn.cursor() as cur:
        for user, n in (("A", 6), ("B", 6), ("C", 2)):
            for i in range(n):
                cur.execute("INSERT INTO transactions (txn_id, user_id, amount, payee_id, city, event_time,"
                            " device_id, channel) VALUES (%s, %s, 100, 'P', 'Pune', now(), 'D', 'UPI')",
                            (f"{user}{i}", user))
    assert profiles.refresh() == 2
    assert profiles.load(["A", "nobody"]) == [("A", 6, 100.0, 100.0, 100.0)]
