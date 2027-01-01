"""Everything the dashboard reads from Postgres. No Streamlit here, so tests can run it.

Precision, recall and latency come from streaming/score.py, so the dashboard and
`python -m streaming.score` always use the same definitions.

Times shown to people are India time (IST), as naive timestamps.
"""
from __future__ import annotations

from streaming.score import SQL as SCORE_SQL

BUCKET_S = 10
# A payment reaches Postgres a few seconds after it is made. Buckets newer than
# this are still filling, so they are left out instead of showing a false dip.
SETTLE_S = 10

TPS_SQL = """
WITH edge AS (
    SELECT to_timestamp(floor(extract(epoch FROM now() - make_interval(secs => %(settle)s))
                              / %(bucket)s) * %(bucket)s) AS until
),
buckets AS (
    SELECT generate_series(until - make_interval(mins => %(minutes)s),
                           until - make_interval(secs => %(bucket)s),
                           make_interval(secs => %(bucket)s)) AS start
    FROM edge
),
counts AS (
    SELECT to_timestamp(floor(extract(epoch FROM event_time) / %(bucket)s) * %(bucket)s) AS start,
           count(*) AS n
    FROM transactions, edge
    WHERE event_time >= until - make_interval(mins => %(minutes)s) AND event_time < until
    GROUP BY 1
)
SELECT b.start AT TIME ZONE 'Asia/Kolkata' AS time,
       coalesce(c.n, 0)::float8 / %(bucket)s AS tps
FROM buckets b LEFT JOIN counts c USING (start)
ORDER BY b.start
"""

# LEFT JOIN: an alert can be written before its transaction row (see init.sql).
FEED_SQL = """
SELECT to_char(a.created_at AT TIME ZONE 'Asia/Kolkata', 'DD Mon HH24:MI:SS') AS raised,
       a.severity, a.rule, a.user_id, t.city, t.amount::float8 AS amount,
       a.risk_score::float8 AS risk_score,
       extract(epoch FROM a.created_at - a.event_time)::float8 AS latency_s,
       a.details
FROM alerts a LEFT JOIN transactions t USING (txn_id)
ORDER BY a.created_at DESC, a.alert_id DESC LIMIT %(limit)s
"""

BY_RULE_SQL = """
SELECT r.rule, count(a.alert_id) AS alerts
FROM (VALUES ('VELOCITY'), ('AMOUNT_SPIKE'), ('IMPOSSIBLE_TRAVEL'), ('ML_ANOMALY')) r(rule)
LEFT JOIN alerts a ON a.rule = r.rule
                  AND a.event_time > now() - make_interval(mins => %(minutes)s)
GROUP BY r.rule ORDER BY alerts DESC, r.rule
"""

BY_CITY_SQL = """
SELECT coalesce(t.city, 'Unknown') AS city, count(*) AS alerts
FROM alerts a LEFT JOIN transactions t USING (txn_id)
WHERE a.event_time > now() - make_interval(mins => %(minutes)s)
GROUP BY 1 ORDER BY alerts DESC, city
"""

LATENCY_SQL = """
SELECT avg(s)::float8, (percentile_cont(0.95) WITHIN GROUP (ORDER BY s))::float8
FROM (SELECT extract(epoch FROM created_at - event_time) AS s FROM alerts
      WHERE event_time > now() - make_interval(mins => %(minutes)s) AND rule <> 'ML_ANOMALY') x
"""


def rows(cur, sql: str, **params) -> list[dict]:
    cur.execute(sql, params)
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, r)) for r in cur.fetchall()]


def tps_series(cur, minutes: int = 10) -> list[dict]:
    return rows(cur, TPS_SQL, minutes=minutes, bucket=BUCKET_S, settle=SETTLE_S)


def alert_feed(cur, limit: int = 50) -> list[dict]:
    out = rows(cur, FEED_SQL, limit=limit)
    for r in out:
        r["why"] = explain(r["rule"], r.pop("details") or {})
    return out


def explain(rule: str, d: dict) -> str:
    """One readable phrase from an alert's details."""
    try:
        if rule == "VELOCITY":
            return f"{d['txn_count']} payments in 1 min, ₹{d['total_amount']:,.0f} to {d['payees']} payees"
        if rule == "AMOUNT_SPIKE":
            return f"{d['ratio']:.0f}x the usual ₹{d['median_amount']:,.0f}"
        if rule == "IMPOSSIBLE_TRAVEL":
            return f"{d['from_city']} to {d['to_city']}, {d['km']:,.0f} km in {d['minutes']:.1f} min"
        if rule == "ML_ANOMALY":
            signs = [f"{d['ratio']:.1f}x the usual amount"]
            if d["km_from_usual"]:
                signs.append(f"{d['km_from_usual']:,.0f} km from the usual city")
            if d["payments_last_min"] > 1:
                signs.append(f"{d['payments_last_min']} payments in 1 min")
            signs += [s for k, s in (("new_device", "new device"), ("new_payee", "new payee")) if d[k]]
            return ", ".join(signs)
    except (KeyError, TypeError, ValueError):
        pass
    return str(d)


def alerts_by_rule(cur, minutes: int) -> list[dict]:
    return rows(cur, BY_RULE_SQL, minutes=minutes)


def alerts_by_city(cur, minutes: int) -> list[dict]:
    return rows(cur, BY_CITY_SQL, minutes=minutes)


def last_payment_age(cur):
    """Seconds since the newest stored payment, or None if there are none."""
    cur.execute("SELECT extract(epoch FROM now() - max(event_time))::float8 FROM transactions")
    return cur.fetchone()[0]


def quality(cur, minutes: int) -> dict:
    """Precision, recall and latency: per rule, and overall for the three rules. The
    model is left out of the overall numbers: it looks for the same fraud again."""
    cur.execute(SCORE_SQL, {"minutes": minutes})
    rules = []
    for rule, alerts, true_alerts, cases, caught, avg_s, p95_s in cur.fetchall():
        rules.append({"rule": rule, "alerts": int(alerts), "true_alerts": int(true_alerts),
                      "cases": int(cases), "caught": int(caught),
                      "precision": ratio(true_alerts, alerts), "recall": ratio(caught, cases),
                      "avg_s": None if avg_s is None else float(avg_s),
                      "p95_s": None if p95_s is None else float(p95_s)})
    total = {k: sum(r[k] for r in rules if r["rule"] != "ML_ANOMALY") for k in ("alerts", "true_alerts", "cases", "caught")}
    cur.execute(LATENCY_SQL, {"minutes": minutes})
    avg_s, p95_s = cur.fetchone()
    total.update(precision=ratio(total["true_alerts"], total["alerts"]),
                 recall=ratio(total["caught"], total["cases"]), avg_s=avg_s, p95_s=p95_s)
    return {"rules": sorted(rules, key=lambda r: r["rule"]), "overall": total}


def ratio(num, den):
    return int(num) / int(den) if den else None
