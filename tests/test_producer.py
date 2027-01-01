import sys
from collections import defaultdict
from datetime import datetime
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "generator"))

from producer import FAR_KM, TransactionGenerator, distance_km  # noqa: E402

FIELDS = {"txn_id", "user_id", "amount", "payee_id", "city", "timestamp",
          "device_id", "channel", "is_fraud_injected", "fraud_type"}


def simulate(n=20000, seed=7):
    gen = TransactionGenerator(n_users=1000, fraud_rate=0.015, seed=seed)
    now = 1_700_000_000.0
    txns = []
    for _ in range(n):
        txns.append(gen.next_transaction(now))
        now += gen.rng.uniform(0.1, 0.5)
    return gen, txns


GEN, TXNS = simulate()


def ts(txn):
    return datetime.fromisoformat(txn["timestamp"]).timestamp()


def test_message_shape():
    for t in TXNS[:500]:
        assert set(t) == FIELDS
        assert t["amount"] > 0
        assert t["channel"] in ("UPI", "card")
    assert len({t["txn_id"] for t in TXNS}) == len(TXNS)


def test_fraud_share_is_one_to_two_percent():
    share = sum(t["is_fraud_injected"] for t in TXNS) / len(TXNS)
    assert 0.01 <= share <= 0.02, share
    assert {t["fraud_type"] for t in TXNS if t["fraud_type"]} == {
        "burst", "spike", "impossible_travel"}


def test_normal_payments_stay_home_and_in_range():
    for t in TXNS:
        if not t["is_fraud_injected"]:
            user = GEN.users_by_id[t["user_id"]]
            assert t["city"] == user.home_city
            assert user.amount_low <= t["amount"] <= user.amount_high


def test_spike_is_far_above_usual_range():
    for t in TXNS:
        if t["fraud_type"] == "spike":
            assert t["amount"] >= 5 * GEN.users_by_id[t["user_id"]].amount_high


def test_impossible_travel_is_impossible():
    last_seen = {}
    for t in TXNS:
        if t["fraud_type"] == "impossible_travel":
            prev = last_seen[t["user_id"]]
            km = distance_km(prev["city"], t["city"])
            hours = (ts(t) - ts(prev)) / 3600
            assert km >= FAR_KM
            assert km / hours > 1000  # faster than a plane
        last_seen[t["user_id"]] = t


def test_bursts_are_many_payments_within_a_minute():
    by_user = defaultdict(list)
    for t in TXNS:
        if t["fraud_type"] == "burst":
            by_user[t["user_id"]].append(ts(t))
    assert by_user
    for times in by_user.values():
        assert len(times) >= 6
        assert times[5] - times[0] <= 60  # first 6 of the burst in under a minute


def test_backfill_sends_past_payments_without_waiting(capsys):
    import json
    from datetime import datetime, timezone

    from generator.producer import main
    main(["--dry-run", "-n", "50", "--users", "20", "--backfill-minutes", "60", "--seed", "1"])
    times = [datetime.fromisoformat(json.loads(line)["timestamp"])
             for line in capsys.readouterr().out.splitlines()]
    age = [(datetime.now(timezone.utc) - t).total_seconds() for t in times]
    assert len(times) == 50 and times == sorted(times)
    assert 3500 < min(age) and max(age) < 3700


@pytest.mark.parametrize("backfill, past", [(0, 0), (1, 120)])
def test_live_payments_are_paced(monkeypatch, capsys, backfill, past):
    """Every live payment is followed by a wait, also after a backfill."""
    from generator import producer

    class Clock:
        now, sleeps = 1_800_000_000.0, 0

        def time(self):
            self.now += 0.0001          # running the code takes a little time too
            return self.now

        def sleep(self, seconds):
            self.now += seconds
            self.sleeps += 1
    clock = Clock()
    monkeypatch.setattr(producer, "time", clock)
    producer.main(["--dry-run", "-n", "220", "--users", "20", "--min-delay", "0.5", "--max-delay", "0.5",
                   "--backfill-minutes", str(backfill)])
    assert abs(clock.sleeps - (220 - past)) <= 2
