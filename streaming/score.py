"""Score the detector against the generator's answer key (is_fraud_injected, fraud_type).

    python -m streaming.score              # all data
    python -m streaming.score --minutes 30 # only the last 30 minutes of events

Each rule is scored against the fraud pattern it is meant to catch:
  VELOCITY ~ burst, AMOUNT_SPIKE ~ spike, IMPOSSIBLE_TRAVEL ~ impossible_travel.
ML_ANOMALY, the Isolation Forest, is scored against all three.

precision  share of the rule's alerts that point at planted fraud (any type).
           A VELOCITY alert counts if its window holds a fraud payment by that user.
recall     share of the pattern's planted cases the rule caught. For burst, a case
           is one burst (a user's burst payments), caught if any VELOCITY window
           covers one of them. For the others, a case is one payment.
latency    alerts.created_at - event_time of the triggering payment.

This is the only code that reads the answer key, and it runs outside the stream.
"""
from __future__ import annotations

import argparse

from streaming.profiles import connect

SQL = """
-- NOT MATERIALIZED lets the per-alert lookups use the tables' indexes. Without it,
-- each one scans every transaction, which takes minutes on a day of data.
WITH t AS NOT MATERIALIZED (
    SELECT * FROM transactions WHERE event_time > now() - make_interval(mins => %(minutes)s)
),
a AS NOT MATERIALIZED (
    SELECT a.* FROM alerts a WHERE a.event_time > now() - make_interval(mins => %(minutes)s)
),
-- precision: is each alert about planted fraud?
judged AS (
    SELECT a.rule,
           CASE WHEN a.rule = 'VELOCITY' THEN EXISTS (
                    SELECT 1 FROM t WHERE t.user_id = a.user_id AND t.is_fraud_injected
                      AND t.event_time >= a.window_start AND t.event_time < a.window_end)
                ELSE coalesce((SELECT t.is_fraud_injected FROM t WHERE t.txn_id = a.txn_id), false)
           END AS hit,
           extract(epoch FROM a.created_at - a.event_time) AS latency_s
    FROM a
),
prec AS (
    SELECT rule, count(*) AS alerts, sum(hit::int) AS true_alerts,
           round(avg(latency_s)::numeric, 1) AS avg_latency_s,
           round((percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_s))::numeric, 1) AS p95_latency_s
    FROM judged GROUP BY rule
),
-- recall: was each planted case caught by its own rule, and by the model?
planted AS (
    SELECT 'VELOCITY' AS rule, user_id, bool_or(caught) AS caught, bool_or(by_model) AS by_model FROM (
        SELECT t.user_id, t.event_time,
               -- payments of one burst are seconds apart; a new burst starts after a 5-min gap
               sum(gap::int) OVER (PARTITION BY t.user_id ORDER BY t.event_time) AS burst_no,
               EXISTS (SELECT 1 FROM a WHERE a.rule = 'VELOCITY' AND a.user_id = t.user_id
                         AND t.event_time >= a.window_start AND t.event_time < a.window_end) AS caught,
               EXISTS (SELECT 1 FROM a WHERE a.rule = 'ML_ANOMALY' AND a.txn_id = t.txn_id) AS by_model
        FROM (SELECT *, coalesce(event_time - lag(event_time) OVER (PARTITION BY user_id
                                 ORDER BY event_time) > interval '5 minutes', true) AS gap
              FROM t WHERE fraud_type = 'burst') t
    ) b GROUP BY user_id, burst_no
    UNION ALL
    SELECT CASE t.fraud_type WHEN 'spike' THEN 'AMOUNT_SPIKE' ELSE 'IMPOSSIBLE_TRAVEL' END,
           t.user_id,
           EXISTS (SELECT 1 FROM a WHERE a.txn_id = t.txn_id
                     AND a.rule = CASE t.fraud_type WHEN 'spike' THEN 'AMOUNT_SPIKE'
                                                    ELSE 'IMPOSSIBLE_TRAVEL' END),
           EXISTS (SELECT 1 FROM a WHERE a.txn_id = t.txn_id AND a.rule = 'ML_ANOMALY')
    FROM t WHERE t.fraud_type IN ('spike', 'impossible_travel')
),
cases AS (
    SELECT rule, caught FROM planted
    UNION ALL
    SELECT 'ML_ANOMALY', by_model FROM planted
),
rec AS (
    SELECT rule, count(*) AS cases, sum(caught::int) AS caught FROM cases GROUP BY rule
)
SELECT r.rule, coalesce(p.alerts, 0), coalesce(p.true_alerts, 0), coalesce(c.cases, 0),
       coalesce(c.caught, 0), p.avg_latency_s, p.p95_latency_s
FROM (VALUES ('VELOCITY'), ('AMOUNT_SPIKE'), ('IMPOSSIBLE_TRAVEL'), ('ML_ANOMALY')) r(rule)
LEFT JOIN prec p USING (rule) LEFT JOIN rec c USING (rule)
"""


def pct(num, den) -> str:
    return f"{100 * num / den:5.1f}%" if den else "    -"


def main(argv=None) -> None:
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--minutes", type=int, default=60 * 24 * 365,
                   help="only score events from the last N minutes")
    args = p.parse_args(argv)
    conn = connect()
    try:
        with conn, conn.cursor() as cur:
            cur.execute("SELECT count(*), count(*) FILTER (WHERE is_fraud_injected) FROM transactions"
                        " WHERE event_time > now() - make_interval(mins => %s)", (args.minutes,))
            n, n_fraud = cur.fetchone()
            cur.execute(SQL, {"minutes": args.minutes})
            rows = cur.fetchall()
    finally:
        conn.close()
    print(f"transactions: {n}, planted fraud payments: {n_fraud}\n")
    print(f"{'rule':<18} {'alerts':>7} {'precision':>9} {'cases':>6} {'recall':>7}"
          f" {'avg lat':>8} {'p95 lat':>8}")
    for rule, alerts, true_alerts, cases, caught, avg_s, p95_s in rows:
        lat = lambda s: f"{s:7.1f}s" if s is not None else "       -"
        print(f"{rule:<18} {alerts:>7} {pct(true_alerts, alerts):>9} {cases:>6}"
              f" {pct(caught, cases):>7} {lat(avg_s)} {lat(p95_s)}")


if __name__ == "__main__":
    main()
