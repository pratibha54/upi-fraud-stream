"""Send payments faster and faster, and find where the detector stops keeping up.

    docker compose run --rm --no-deps detector python3 -m scripts.load_test
    docker compose run --rm --no-deps detector python3 -m scripts.load_test --rates 500 2000 --duration 30

Stop the normal generator first. It runs in its own container, so it can still report
if the detector crashes. After a short warm-up that is not reported, for each rate
it prints:
  sent/s      what the producers really managed
  delay p50, p95   payment made -> row in Postgres
  drain       time after the last payment until every row was stored
  alert delay average time from payment to alert
A rate "keeps up" if every row arrives, with p95 delay and drain both under 10 s.

Its users are called LT..., and their rows are deleted again after each rate (see --keep).
"""
from __future__ import annotations

import argparse
import json
import multiprocessing as mp
import os
import time

from generator.producer import TransactionGenerator, make_producer
from streaming.profiles import connect

USERS_PER_TPS = 60       # keeps each user near 1 payment a minute at every rate
LIMIT_S = 10
WARM_UP_RATE = 200


def worker(no, run, rate, seconds, ready, go, sent) -> None:
    gen = TransactionGenerator(max(int(rate * USERS_PER_TPS), 50))
    for u in gen.users:                       # own users per worker, so each stays in order
        u.user_id = f"LT{run}-{no}-{u.user_id}"
    producer = make_producer(os.getenv("KAFKA_BOOTSTRAP", "localhost:19092"))
    errors = []
    ready.release()
    go.wait()
    start = time.time()
    while (elapsed := time.time() - start) < seconds:
        while gen.sent < elapsed * rate and time.time() - start < seconds:
            txn = gen.next_transaction(time.time())
            producer.send(os.getenv("KAFKA_TOPIC", "upi.transactions"),
                          key=txn["user_id"].encode(),
                          value=json.dumps(txn).encode()).add_errback(errors.append)
        time.sleep(0.005)
    producer.flush()
    producer.close()
    sent.put(gen.sent - len(errors))


def one(cur, sql, *params):
    cur.execute(sql, params)
    return cur.fetchone()


def step(cur, run: str, rate: int, seconds: int, workers: int, timeout: int) -> dict:
    ready, go, sent = mp.Semaphore(0), mp.Event(), mp.Queue()
    procs = [mp.Process(target=worker, args=(i, run, rate / workers, seconds, ready, go, sent),
                        daemon=True) for i in range(workers)]
    for p in procs:
        p.start()
    for _ in procs:
        if not ready.acquire(timeout=180):
            raise SystemExit("a producer did not start; is Kafka running?")
    go.set()
    total = sum(sent.get(timeout=seconds + 120) for _ in procs)
    stopped, stored, like = time.time(), 0, f"LT{run}-%"
    while time.time() - stopped < timeout:
        stored = one(cur, "SELECT count(*) FROM transactions WHERE user_id LIKE %s", like)[0]
        if stored >= total:
            break
        time.sleep(0.5)
    drain = time.time() - stopped
    p50, p95 = one(cur, "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY s), percentile_cont(0.95)"
                        " WITHIN GROUP (ORDER BY s) FROM (SELECT extract(epoch FROM ingested_at -"
                        " event_time)::float8 AS s FROM transactions WHERE user_id LIKE %s) x", like)
    time.sleep(5)        # the velocity and travel queries may finish a little later
    alerts, alert_s = one(cur, "SELECT count(*), avg(extract(epoch FROM created_at - event_time))::float8"
                               " FROM alerts WHERE user_id LIKE %s", like)
    return {"rate": rate, "sent_s": total / seconds, "p50": p50 or 0, "p95": p95 or 0,
            "drain": drain, "lost": total - stored, "alerts": alerts, "alert_s": alert_s or 0,
            "ok": keeps_up(total, stored, p95 or 0, drain)}


def keeps_up(sent: int, stored: int, p95: float, drain: float) -> bool:
    return stored >= sent > 0 and p95 < LIMIT_S and drain < LIMIT_S


def table(results: list[dict]) -> str:
    lines = ["| Target/s | Sent/s | Delay p50 | Delay p95 | Drain | Alerts | Alert delay | Keeps up? |",
             "|---:|---:|---:|---:|---:|---:|---:|:---:|"]
    for r in results:
        lines.append(f"| {r['rate']:,} | {r['sent_s']:,.0f} | {r['p50']:.1f} s | {r['p95']:.1f} s | "
                     f"{r['drain']:.1f} s | {r['alerts']:,} | {r['alert_s']:.1f} s | "
                     f"{'yes' if r['ok'] else 'no'} |")
    return "\n".join(lines)


def cleanup(cur, run: str) -> None:
    for t in ("alerts", "transactions", "user_profiles"):
        cur.execute(f"DELETE FROM {t} WHERE user_id LIKE %s", (f"LT{run}-%",))


def main(argv=None) -> None:
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--rates", type=int, nargs="+", default=[100, 1000, 5000])
    p.add_argument("--duration", type=int, default=60, help="seconds per rate")
    p.add_argument("--workers", type=int, default=4, help="producer processes")
    p.add_argument("--timeout", type=int, default=180, help="longest wait for the backlog to drain")
    p.add_argument("--keep", action="store_true", help="keep the test payments in Postgres")
    args = p.parse_args(argv)
    conn = connect()
    conn.autocommit = True
    cur = conn.cursor()
    runs, results = [], []
    try:
        print("warming up", flush=True)
        for rate in [WARM_UP_RATE] + args.rates:
            if runs and not args.keep:
                cleanup(cur, runs[-1])       # so one rate's data does not slow the next
            runs.append(f"{int(time.time())}")
            r = step(cur, runs[-1], rate, args.duration, args.workers, args.timeout)
            if len(runs) == 1:
                continue
            results.append(r)
            print(f"{rate:,}/s: p95 {r['p95']:.1f} s, drain {r['drain']:.1f} s, "
                  f"not stored {r['lost']:,}, keeps up: {r['ok']}", flush=True)
    finally:
        if not args.keep:
            for run in runs:
                cleanup(cur, run)
        conn.close()
    print("\n" + table(results))


if __name__ == "__main__":
    main()
