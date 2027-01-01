"""Features for the Isolation Forest, the model that runs beside the three rules.

Training and live scoring run the same SQL, so the model sees features computed in
exactly the same way in both. Each payment is compared only with the same user's
earlier payments (their last 50), never with later ones.

The answer key (is_fraud_injected, fraud_type) is not read here.
"""
from __future__ import annotations

import numpy as np

from streaming.geo import distance_km

MIN_HISTORY = 5          # like AMOUNT_SPIKE: no opinion on a user we barely know
FEATURES = ["amount_vs_usual", "km_from_usual", "device_share", "payee_share", "payments_last_min"]

_SQL = """
SELECT t.txn_id, t.user_id, t.event_time, t.amount::float8 AS amount, t.city,
       h.median_amount, h.usual_city, h.device_share, h.payee_share, h.payments_last_min
FROM transactions t
CROSS JOIN LATERAL (
    SELECT count(*) AS n,
           percentile_cont(0.5) WITHIN GROUP (ORDER BY p.amount::float8) AS median_amount,
           mode() WITHIN GROUP (ORDER BY p.city) AS usual_city,
           avg((p.device_id = t.device_id)::int)::float8 AS device_share,
           avg((p.payee_id = t.payee_id)::int)::float8 AS payee_share,
           1 + count(*) FILTER (WHERE p.event_time > t.event_time - interval '1 minute')
               AS payments_last_min
    FROM (SELECT amount, city, device_id, payee_id, event_time FROM transactions
          WHERE user_id = t.user_id AND event_time < t.event_time
          ORDER BY event_time DESC LIMIT 50) p
) h
WHERE h.n >= %(min_history)s
"""
ALL_SQL = _SQL + " ORDER BY t.event_time"
BATCH_SQL = _SQL + " AND t.txn_id = ANY(%(txn_ids)s)"


def fetch(cur, txn_ids=None) -> list[dict]:
    """Payments with their history columns: all of them, or only `txn_ids`."""
    cur.execute(ALL_SQL if txn_ids is None else BATCH_SQL,
                {"min_history": MIN_HISTORY, "txn_ids": txn_ids})
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, r)) for r in cur.fetchall()]


def matrix(rows: list[dict]) -> np.ndarray:
    """One line of numbers per payment, in the order of FEATURES."""
    return np.array([[np.log(r["amount"] / max(r["median_amount"], 1.0)),
                      distance_km(r["usual_city"], r["city"]) or 0.0,
                      r["device_share"], r["payee_share"], r["payments_last_min"]]
                     for r in rows], dtype=float).reshape(-1, len(FEATURES))
