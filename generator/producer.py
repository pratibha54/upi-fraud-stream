"""Simulated UPI/card payment producer with planted, labelled fraud.

Every 0.1-0.5 s it sends one transaction as JSON to Kafka, keyed by user_id so
all of a user's payments go to one partition and stay in order.

About 1-2% of messages are planted fraud. Each pattern has one main signal, so
you can later measure how well each detection rule catches its own pattern:

    burst              6-10 payments by one user within about a minute,
                       to new payees, mostly from a new device
    spike              one payment 10-40x the user's usual maximum, to a new payee
    impossible_travel  a payment from a city 1,000+ km from the user's home,
                       1-5 minutes after a normal payment at home, new device

The fields is_fraud_injected and fraud_type are the answer key. The detection
job must never read them; use them only to score its alerts afterwards.

    python generator/producer.py                     # run until Ctrl+C
    python generator/producer.py -n 500              # send 500, then stop
    python generator/producer.py --dry-run -n 20     # print JSON, no Kafka
"""
from __future__ import annotations

import argparse
import heapq
import itertools
import json
import math
import os
import random
import sys
import time
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable, Dict, List, Optional

from faker import Faker

# (latitude, longitude, weight for choosing home cities)
CITIES: Dict[str, tuple] = {
    "Mumbai": (19.0760, 72.8777, 12),
    "Delhi": (28.7041, 77.1025, 12),
    "Bengaluru": (12.9716, 77.5946, 10),
    "Hyderabad": (17.3850, 78.4867, 8),
    "Chennai": (13.0827, 80.2707, 8),
    "Kolkata": (22.5726, 88.3639, 7),
    "Pune": (18.5204, 73.8567, 6),
    "Ahmedabad": (23.0225, 72.5714, 5),
    "Jaipur": (26.9124, 75.7873, 4),
    "Lucknow": (26.8467, 80.9462, 4),
    "Chandigarh": (30.7333, 76.7794, 3),
    "Indore": (22.7196, 75.8577, 3),
    "Bhopal": (23.2599, 77.4126, 2),
    "Patna": (25.5941, 85.1376, 2),
    "Kochi": (9.9312, 76.2673, 2),
    "Guwahati": (26.1445, 91.7362, 2),
}

N_PAYEES = 5000
FAR_KM = 1000  # minimum distance for an impossible-travel city

FRAUD_WEIGHTS = {"burst": 0.3, "spike": 0.35, "impossible_travel": 0.35}


def distance_km(city_a: str, city_b: str) -> float:
    """Great-circle distance between two cities in CITIES."""
    lat1, lon1, _ = CITIES[city_a]
    lat2, lon2, _ = CITIES[city_b]
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * 6371 * math.asin(math.sqrt(a))


@dataclass
class User:
    user_id: str
    name: str
    home_city: str
    typical_amount: float  # median spend, INR
    amount_low: float  # usual spending range
    amount_high: float
    usual_payees: List[str]
    devices: List[str]
    upi_share: float  # chance a payment is UPI rather than card


class TransactionGenerator:
    """Builds transactions. Knows nothing about Kafka or wall-clock sleeping,
    so tests can drive it with a fake clock."""

    def __init__(self, n_users: int = 1000, fraud_rate: float = 0.015,
                 seed: Optional[int] = None):
        self.rng = random.Random(seed)
        self.fake = Faker("en_IN")
        if seed is not None:
            self.fake.seed_instance(seed)
        self.fraud_rate = fraud_rate
        self.payees = [f"P{i:05d}" for i in range(1, N_PAYEES + 1)]
        self.users = [self._make_user(i) for i in range(1, n_users + 1)]
        self.users_by_id = {u.user_id: u for u in self.users}

        # Fraud steps waiting for their time: (due_epoch, seq, build_fn)
        self._scheduled: list = []
        self._seq = itertools.count()
        self._fraud_planned = 0

        self.sent = 0
        self.fraud_sent = Counter()

    # ---- setup -------------------------------------------------------------

    def _make_user(self, i: int) -> User:
        rng = self.rng
        names, weights = zip(*((c, w) for c, (_, _, w) in CITIES.items()))
        typical = min(max(rng.lognormvariate(math.log(600), 0.9), 50), 20000)
        return User(
            user_id=f"U{i:05d}",
            name=self.fake.name(),
            home_city=rng.choices(names, weights)[0],
            typical_amount=round(typical, 2),
            amount_low=round(max(typical * 0.2, 1), 2),
            amount_high=round(typical * 4, 2),
            usual_payees=rng.sample(self.payees, rng.randint(3, 8)),
            devices=[self._new_device() for _ in range(rng.choice([1, 1, 2]))],
            upi_share=rng.uniform(0.6, 0.95),
        )

    def _new_device(self) -> str:
        return "dev-" + self.fake.hexify("^^^^^^^^^^^^")

    def _new_payee(self, user: User) -> str:
        while True:
            payee = self.rng.choice(self.payees)
            if payee not in user.usual_payees:
                return payee

    def _channel(self, user: User) -> str:
        return "UPI" if self.rng.random() < user.upi_share else "card"

    def _normal_amount(self, user: User) -> float:
        amount = self.rng.lognormvariate(math.log(user.typical_amount), 0.5)
        return round(min(max(amount, user.amount_low), user.amount_high), 2)

    # ---- building messages -------------------------------------------------

    def _txn(self, user: User, now: float, amount: float, payee: str, city: str,
             device: str, fraud_type: Optional[str] = None) -> dict:
        return {
            "txn_id": self.fake.uuid4(),
            "user_id": user.user_id,
            "amount": amount,
            "payee_id": payee,
            "city": city,
            "timestamp": datetime.fromtimestamp(now, timezone.utc)
                                 .isoformat(timespec="milliseconds"),
            "device_id": device,
            "channel": self._channel(user),
            "is_fraud_injected": fraud_type is not None,
            "fraud_type": fraud_type,
        }

    def _normal(self, user: User, now: float) -> dict:
        rng = self.rng
        payee = (rng.choice(user.usual_payees) if rng.random() < 0.85
                 else self._new_payee(user))
        device = user.devices[0] if rng.random() < 0.9 else rng.choice(user.devices)
        return self._txn(user, now, self._normal_amount(user), payee,
                         user.home_city, device)

    # ---- fraud planting ----------------------------------------------------

    def _schedule(self, due: float, build: Callable[[float], dict]) -> None:
        heapq.heappush(self._scheduled, (due, next(self._seq), build))

    def _wants_fraud(self) -> bool:
        # Plant more fraud whenever planted fraud falls below the target share.
        # The random check spreads scenarios out instead of firing at once.
        behind = self._fraud_planned < self.fraud_rate * (self.sent + 1)
        return behind and self.rng.random() < 0.2

    def _plant_fraud(self, now: float) -> None:
        kind = self.rng.choices(list(FRAUD_WEIGHTS), list(FRAUD_WEIGHTS.values()))[0]
        user = self.rng.choice(self.users)
        getattr(self, "_plant_" + kind)(user, now)

    def _plant_burst(self, user: User, now: float) -> None:
        rng = self.rng
        device = self._new_device() if rng.random() < 0.7 else user.devices[0]
        due = now
        for _ in range(rng.randint(6, 10)):
            amount = round(user.amount_high * rng.uniform(0.5, 1.5), 2)
            payee = self._new_payee(user)
            self._schedule(due, lambda t, a=amount, p=payee: self._txn(
                user, t, a, p, user.home_city, device, "burst"))
            self._fraud_planned += 1
            due += rng.uniform(1, 8)  # whole burst fits in about a minute

    def _plant_spike(self, user: User, now: float) -> None:
        amount = round(user.amount_high * self.rng.uniform(10, 40), -2)
        payee = self._new_payee(user)
        self._schedule(now, lambda t: self._txn(
            user, t, amount, payee, user.home_city, user.devices[0], "spike"))
        self._fraud_planned += 1

    def _plant_impossible_travel(self, user: User, now: float) -> None:
        far = [c for c in CITIES if distance_km(user.home_city, c) >= FAR_KM]
        city = self.rng.choice(far)
        device = self._new_device()
        amount = round(user.amount_high * self.rng.uniform(0.5, 2), 2)
        payee = self._new_payee(user)
        # A genuine payment at home first, then the "same person" far away.
        self._schedule(now, lambda t: self._normal(user, t))
        self._schedule(now + self.rng.uniform(60, 300), lambda t: self._txn(
            user, t, amount, payee, city, device, "impossible_travel"))
        self._fraud_planned += 1

    # ---- public ------------------------------------------------------------

    def next_transaction(self, now: float) -> dict:
        if self._wants_fraud():
            self._plant_fraud(now)
        if self._scheduled and self._scheduled[0][0] <= now:
            txn = heapq.heappop(self._scheduled)[2](now)
        else:
            txn = self._normal(self.rng.choice(self.users), now)
        self.sent += 1
        if txn["fraud_type"]:
            self.fraud_sent[txn["fraud_type"]] += 1
        return txn

    def stats(self) -> str:
        total_fraud = sum(self.fraud_sent.values())
        share = 100 * total_fraud / self.sent if self.sent else 0.0
        kinds = ", ".join(f"{k}={v}" for k, v in sorted(self.fraud_sent.items()))
        return f"sent={self.sent} fraud={total_fraud} ({share:.2f}%) [{kinds}]"


# ---- Kafka -----------------------------------------------------------------

def make_producer(bootstrap: str):
    from kafka import KafkaProducer
    from kafka.errors import KafkaError

    try:
        return KafkaProducer(
            bootstrap_servers=bootstrap,
            acks="all",
            retries=5,
            linger_ms=10,
            # One request in flight at a time, so a retry can never reorder a
            # user's payments. Our rate is low, so this costs nothing.
            max_in_flight_requests_per_connection=1,
        )
    except KafkaError as exc:
        sys.exit(f"Cannot reach Kafka at {bootstrap} ({exc}). Is the stack "
                 "running? (docker compose ps)")


def _on_send_error(exc: Exception) -> None:
    print(f"send failed: {exc}", file=sys.stderr)


def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:19092"))
    p.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "upi.transactions"))
    p.add_argument("--users", type=int, default=1000)
    p.add_argument("--fraud-rate", type=float, default=0.015,
                   help="share of messages that are planted fraud (default 0.015)")
    p.add_argument("--min-delay", type=float, default=0.1)
    p.add_argument("--max-delay", type=float, default=0.5)
    p.add_argument("-n", "--count", type=int, default=0,
                   help="messages to send; 0 = run until Ctrl+C")
    p.add_argument("--backfill-minutes", type=int, default=0,
                   help="first send this much past traffic at once, then go live. Only for "
                        "an empty stack: a detector that has seen newer payments drops old ones")
    p.add_argument("--seed", type=int, help="make the run repeatable")
    p.add_argument("--dry-run", action="store_true", help="print JSON instead of sending")
    return p.parse_args(argv)


def main(argv=None) -> None:
    args = parse_args(argv)
    gen = TransactionGenerator(args.users, args.fraud_rate, args.seed)
    producer = None if args.dry_run else make_producer(args.bootstrap)
    if producer:
        print(f"sending to {args.topic} at {args.bootstrap} (Ctrl+C to stop)",
              file=sys.stderr)

    # Simulated time while sending past traffic; None once live, and it stays None.
    clock = time.time() - 60 * args.backfill_minutes if args.backfill_minutes else None
    try:
        while args.count == 0 or gen.sent < args.count:
            if clock is not None and clock >= time.time():
                clock = None
            txn = gen.next_transaction(time.time() if clock is None else clock)
            if producer:
                producer.send(args.topic,
                              key=txn["user_id"].encode("utf-8"),
                              value=json.dumps(txn).encode("utf-8")) \
                        .add_errback(_on_send_error)
            else:
                print(json.dumps(txn))
            if gen.sent % 100 == 0:
                print(gen.stats(), file=sys.stderr)
            delay = random.uniform(args.min_delay, args.max_delay)
            if clock is None:
                time.sleep(delay)
            else:
                clock += delay
    except KeyboardInterrupt:
        pass
    finally:
        if producer:
            producer.flush()
            producer.close()
        print("done: " + gen.stats(), file=sys.stderr)


if __name__ == "__main__":
    main()
