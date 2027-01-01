"""The saved Isolation Forest, and how its verdicts become ML_ANOMALY alerts."""
from __future__ import annotations

import json
import os

import numpy as np

from ml.features import FEATURES, fetch, matrix
from streaming.geo import distance_km

RULE = "ML_ANOMALY"
MODEL_PATH = os.getenv("MODEL_PATH", os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                                  "models", "iforest.joblib"))

# Databases created before the model existed do not allow its rule name yet.
ALLOW_RULE_SQL = """
ALTER TABLE alerts DROP CONSTRAINT IF EXISTS alerts_rule_check;
ALTER TABLE alerts ADD CONSTRAINT alerts_rule_check
    CHECK (rule IN ('VELOCITY', 'AMOUNT_SPIKE', 'IMPOSSIBLE_TRAVEL', 'ML_ANOMALY'));
"""


def save(model, path: str = MODEL_PATH) -> None:
    import joblib
    os.makedirs(os.path.dirname(path), exist_ok=True)
    joblib.dump({"model": model, "features": FEATURES}, path)


def load(path: str = MODEL_PATH):
    """The trained model, or None if there is none yet (the rules then run alone)."""
    if not os.path.exists(path):
        return None
    import joblib
    saved = joblib.load(path)
    if saved["features"] != FEATURES:
        raise ValueError(f"{path} was trained on other features; run python3 -m ml.train again")
    return saved["model"]


def allow_rule(conn) -> None:
    with conn, conn.cursor() as cur:
        cur.execute(ALLOW_RULE_SQL)


def anomalies(model, rows: list[dict]) -> list[dict]:
    """Alerts (dicts with ALERT_COLUMNS) for the payments the model calls anomalies."""
    if not rows:
        return []
    out = []
    for r, score in zip(rows, model.decision_function(matrix(rows))):
        if score >= 0:           # scikit-learn: below 0 is an anomaly
            continue
        risk = round(float(np.clip(0.5 - 2.5 * score, 0.5, 1.0)), 3)
        out.append({
            "alert_key": f"{RULE}:{r['txn_id']}", "txn_id": r["txn_id"], "user_id": r["user_id"],
            "rule": RULE, "severity": "HIGH" if risk >= 0.8 else "MEDIUM", "risk_score": risk,
            "details": json.dumps({
                "ratio": round(r["amount"] / max(r["median_amount"], 1.0), 1),
                "km_from_usual": round(distance_km(r["usual_city"], r["city"]) or 0.0),
                "payments_last_min": int(r["payments_last_min"]),
                "new_device": r["device_share"] == 0, "new_payee": r["payee_share"] == 0}),
            "event_time": r["event_time"], "window_start": None, "window_end": None})
    return out


def score_batch(model, conn, txn_ids: list) -> list[dict]:
    with conn, conn.cursor() as cur:
        return anomalies(model, fetch(cur, txn_ids))
