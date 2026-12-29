"""User spending profiles for the AMOUNT_SPIKE rule, and Postgres settings.

The detector calls refresh() about once a minute. It rebuilds user_profiles from
the last 30 days of `transactions`, skipping every transaction that already raised
an alert, so caught fraud does not make the next fraud look normal. It never reads
the answer-key columns.

Run it by hand:  python -m streaming.profiles
"""
from __future__ import annotations

import os

PG = {
    "host": os.getenv("POSTGRES_HOST", "localhost"),
    "port": int(os.getenv("POSTGRES_PORT", "5432")),
    "dbname": os.getenv("POSTGRES_DB", "upi_fraud"),
    "user": os.getenv("POSTGRES_USER", "upi"),
    "password": os.getenv("POSTGRES_PASSWORD", "upi_local_only"),
}

REFRESH_SQL = """
INSERT INTO user_profiles (user_id, txn_count, avg_amount, median_amount, max_amount, updated_at)
SELECT t.user_id,
       count(*),
       round(avg(t.amount), 2),
       round(percentile_cont(0.5) WITHIN GROUP (ORDER BY t.amount)::numeric, 2),
       max(t.amount),
       now()
FROM transactions t
WHERE t.event_time > now() - interval '30 days'
  AND NOT EXISTS (SELECT 1 FROM alerts a WHERE a.txn_id = t.txn_id)
GROUP BY t.user_id
ON CONFLICT (user_id) DO UPDATE SET
    txn_count     = EXCLUDED.txn_count,
    avg_amount    = EXCLUDED.avg_amount,
    median_amount = EXCLUDED.median_amount,
    max_amount    = EXCLUDED.max_amount,
    updated_at    = EXCLUDED.updated_at
"""

SELECT_SQL = "SELECT user_id, txn_count, avg_amount, median_amount, max_amount FROM user_profiles"


def connect():
    import psycopg2
    return psycopg2.connect(**PG)


def refresh() -> list:
    """Rebuild user_profiles and return its rows as tuples."""
    conn = connect()
    try:
        with conn, conn.cursor() as cur:
            cur.execute(REFRESH_SQL)
            cur.execute(SELECT_SQL)
            return [(u, int(n), float(a), float(m), float(x)) for u, n, a, m, x in cur.fetchall()]
    finally:
        conn.close()


if __name__ == "__main__":
    rows = refresh()
    ready = sum(1 for r in rows if r[1] >= 5)
    print(f"user_profiles: {len(rows)} users, {ready} with 5+ payments (enough for AMOUNT_SPIKE)")
