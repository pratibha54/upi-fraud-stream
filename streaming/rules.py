"""Fraud-rule logic with no Spark imports, so it can be unit-tested on its own.

fraud_detector.py does the streaming; the decisions and risk scores live here.
Risk scores run from 0 to 100.
"""
from datetime import datetime
from typing import Iterable, List, Optional, Tuple

# Rule 1, velocity: more than VELOCITY_MAX payments by one user in a window.
VELOCITY_WINDOW = "1 minute"
VELOCITY_SLIDE = "30 seconds"
VELOCITY_MAX = 5

# Rule 2, amount spike: amount above SPIKE_RATIO x the user's average.
SPIKE_RATIO = 5.0
SPIKE_MIN_AMOUNT = 500.0  # ignore small payments, whatever the ratio
MIN_HISTORY = 5  # payments needed before a user's average is trusted

# Rule 3, impossible travel: a different city within this many seconds.
TRAVEL_WINDOW_SECONDS = 30 * 60


def severity(score: int) -> str:
    if score >= 80:
        return "HIGH"
    if score >= 50:
        return "MEDIUM"
    return "LOW"


def velocity_score(count: int) -> int:
    # 6 payments -> 50, each extra one +10, capped at 100
    return min(100, 50 + 10 * (count - VELOCITY_MAX - 1))


def is_spike(amount: float, avg_amount: Optional[float],
             history: Optional[int]) -> bool:
    if not history or history < MIN_HISTORY or not avg_amount:
        return False  # new user: no trustworthy average yet
    return amount >= SPIKE_MIN_AMOUNT and amount > SPIKE_RATIO * avg_amount


def spike_score(ratio: float) -> int:
    # 5x average -> 50, 25x or more -> 100
    return int(min(100, round(50 + 2.5 * (ratio - SPIKE_RATIO))))


def travel_score(gap_seconds: float) -> int:
    return 95 if gap_seconds <= 10 * 60 else 75


def find_travel(last_city: Optional[str], last_time: Optional[datetime],
                events: Iterable[Tuple[str, datetime, str]]
                ) -> Tuple[List[dict], Optional[str], Optional[datetime]]:
    """Check one user's new payments against their last known location.

    events are (txn_id, event_time, city). Returns the alerts and the new
    (last_city, last_time) to keep in state.

    A payment that raises an alert does not move the user's last known
    location: otherwise their next genuine payment at home would look like
    impossible travel too.
    """
    alerts = []
    for txn_id, event_time, city in sorted(events, key=lambda e: e[1]):
        flagged = False
        if last_city is not None and city != last_city:
            gap = abs((event_time - last_time).total_seconds())
            if gap <= TRAVEL_WINDOW_SECONDS:
                flagged = True
                alerts.append({"txn_id": txn_id, "event_time": event_time,
                               "prev_city": last_city, "city": city,
                               "gap_seconds": gap})
        # Late events (older than what we've seen) never move the state back.
        if not flagged and (last_time is None or event_time >= last_time):
            last_city, last_time = city, event_time
    return alerts, last_city, last_time
