"""Train the Isolation Forest on stored payments and compare it with the rules.

    docker compose exec detector python3 -m ml.train
    docker compose restart detector          # the detector loads the model when it starts

The oldest 70% of payments train the model, without labels. The newest 30% test it,
next to the alerts the rules raised for the same payments. The answer key is used
only for that comparison.
"""
from __future__ import annotations

import argparse
import sys

from sklearn.ensemble import IsolationForest

from ml import model as M
from ml.features import fetch, matrix
from streaming.profiles import connect

MIN_PAYMENTS = 2000
BURST_GAP_S = 300        # like streaming/score.py: a new burst starts after a 5-minute gap
KINDS = [("burst", "Burst"), ("spike", "Amount spike"), ("impossible_travel", "Impossible travel")]

# Payments the rules flagged: the one each alert points at, and for VELOCITY every
# payment by that user inside the window.
RULES_SQL = """
SELECT txn_id FROM alerts WHERE rule IN ('AMOUNT_SPIKE', 'IMPOSSIBLE_TRAVEL')
UNION
SELECT t.txn_id FROM alerts a JOIN transactions t
  ON t.user_id = a.user_id AND t.event_time >= a.window_start AND t.event_time < a.window_end
WHERE a.rule = 'VELOCITY'
"""


def train(rows: list[dict], contamination: float) -> IsolationForest:
    return IsolationForest(n_estimators=200, contamination=contamination,
                           random_state=42).fit(matrix(rows))


def fraud_cases(rows: list[dict], fraud: dict) -> list[tuple]:
    """Planted fraud as (kind, txn_ids). One burst of payments is one case.
    `rows` are in time order; `fraud` maps txn_id to its fraud_type."""
    cases, last = [], {}
    for r in rows:
        kind = fraud.get(r["txn_id"])
        if kind is None:
            continue
        if kind == "burst":
            prev = last.get(r["user_id"])
            if prev and (r["event_time"] - prev[0]).total_seconds() <= BURST_GAP_S:
                prev[1].add(r["txn_id"])
                last[r["user_id"]] = (r["event_time"], prev[1])
                continue
            ids = {r["txn_id"]}
            last[r["user_id"]] = (r["event_time"], ids)
            cases.append((kind, ids))
        else:
            cases.append((kind, {r["txn_id"]}))
    return cases


def compare(rows: list[dict], fraud: dict, flagged: dict) -> str:
    """Markdown table. `flagged` maps a detector's name to the txn_ids it flagged."""
    cases = fraud_cases(rows, fraud)
    ids = {r["txn_id"] for r in rows}

    def share(n, d):
        return f"{100 * n / d:.1f}% ({n} of {d})" if d else "-"

    head = "| | " + " | ".join(flagged) + " |"
    lines = [head, "|---|" + "---:|" * len(flagged)]
    hits = {name: f & ids for name, f in flagged.items()}
    lines.append("| Precision (flagged payments that were fraud) | " + " | ".join(
        share(sum(t in fraud for t in h), len(h)) for h in hits.values()) + " |")
    for kind, label in [(None, "All fraud cases")] + KINDS:
        sel = [c for k, c in cases if kind in (None, k)]
        lines.append(f"| Caught: {label} | " + " | ".join(
            share(sum(bool(c & h) for c in sel), len(sel)) for h in hits.values()) + " |")
    return "\n".join(lines)


def main(argv=None) -> None:
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--contamination", type=float, default=0.015,
                   help="share of payments to treat as anomalies (default 0.015)")
    args = p.parse_args(argv)
    conn = connect()
    try:
        with conn, conn.cursor() as cur:
            rows = fetch(cur)
            if len(rows) < MIN_PAYMENTS:
                sys.exit(f"Only {len(rows)} payments have enough history; {MIN_PAYMENTS} are needed. "
                         "Let the generator run longer.")
            cur.execute("SELECT txn_id, fraud_type FROM transactions WHERE is_fraud_injected")
            fraud = dict(cur.fetchall())
            cur.execute(RULES_SQL)
            by_rules = {r[0] for r in cur.fetchall()}
    finally:
        conn.close()

    split = int(len(rows) * 0.7)
    model = train(rows[:split], args.contamination)
    test = rows[split:]
    by_model = {a["txn_id"] for a in M.anomalies(model, test)}
    M.save(model)
    print(f"Trained on {split:,} payments, tested on the next {len(test):,}.\n")
    print(compare(test, fraud, {"Rules": by_rules, "Isolation Forest": by_model,
                                "Either": by_rules | by_model}))
    print(f"\nSaved to {M.MODEL_PATH}. Restart the detector to use it.")


if __name__ == "__main__":
    main()
