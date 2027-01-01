"""Phase 2: real-time fraud detection with Spark Structured Streaming.

Three streaming queries read the upi.transactions topic, each with its own checkpoint:

  transactions  every payment -> Postgres `transactions`; Rule 2 AMOUNT_SPIKE (each
                micro-batch joined with user_profiles from Postgres)
  velocity      Rule 1 VELOCITY: 1-minute sliding window per user, 2-minute watermark
  travel        Rule 3 IMPOSSIBLE_TRAVEL: each user's last city and time kept in
                state (applyInPandasWithState)

If ml/train.py has saved a model, the transactions query also scores each payment
with it and raises ML_ANOMALY alerts. Without a model, the three rules run alone.

Every alert goes to the Postgres `alerts` table and the upi.alerts Kafka topic.

Watermark: Spark tracks the latest event time it has seen. Events up to WATERMARK
(2 minutes) older than that are still counted. Older ones are dropped, and window
or user state older than the watermark is freed, so memory stays bounded.

Restarts: before each micro-batch, Spark writes that batch's Kafka offsets to the
checkpoint, and it marks the batch done once the sink returns. After a crash, it
re-runs the unfinished batch with exactly the same offsets, so nothing is lost.
Every Postgres write is an idempotent upsert keyed on txn_id or alert_key, so the
replay adds no duplicate rows. The Kafka sink is at-least-once: a replay can send
an alert again, and consumers dedupe on alert_key.

    spark-submit streaming/fraud_detector.py        (see README for the full command)
"""
from __future__ import annotations

import json
import os
import sys
import time
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession, functions as F, types as T

from ml import model as ml
from streaming import profiles as prof
from streaming.rules import (ALERT_COLUMNS, collapse_velocity, parse_transactions,
                             spike_alerts, travel_alerts, velocity_alerts)

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:19092")
TXN_TOPIC = os.getenv("KAFKA_TOPIC", "upi.transactions")
ALERT_TOPIC = os.getenv("KAFKA_ALERT_TOPIC", "upi.alerts")
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "checkpoints")
STARTING_OFFSETS = os.getenv("STARTING_OFFSETS", "latest")   # used only on the very first run
TRIGGER = f"{os.getenv('TRIGGER_SECONDS', '2')} seconds"
MAX_OFFSETS = os.getenv("MAX_OFFSETS_PER_TRIGGER", "20000")
WATERMARK = os.getenv("WATERMARK", "2 minutes")
PROFILE_REFRESH_S = int(os.getenv("PROFILE_REFRESH_SECONDS", "60"))


def log(msg: str) -> None:
    print(f"{datetime.now():%H:%M:%S} {msg}", flush=True)


def utc(dt):
    """Spark gives Python naive datetimes in the process's local time zone; make them aware."""
    if dt is None:
        return None
    return dt.astimezone(timezone.utc)


# ---- Postgres writes ---------------------------------------------------------
TXN_SQL = """
INSERT INTO transactions (txn_id, user_id, amount, payee_id, city, event_time,
                          device_id, channel, is_fraud_injected, fraud_type)
VALUES %s
ON CONFLICT (txn_id) DO NOTHING
"""


def write_txn_partition(rows) -> None:
    """Runs on the executors: one connection per partition."""
    from psycopg2.extras import execute_values
    batch = [(r.txn_id, r.user_id, r.amount, r.payee_id, r.city, utc(r.event_time),
              r.device_id, r.channel, bool(r.is_fraud_injected), r.fraud_type) for r in rows]
    if not batch:
        return
    conn = prof.connect()
    try:
        with conn, conn.cursor() as cur:
            execute_values(cur, TXN_SQL, batch, page_size=2000)
    finally:
        conn.close()


# A VELOCITY window is skipped when the same user already has a VELOCITY alert
# for an overlapping window (one burst, one alert). On a replay, a row conflicts
# with its own alert_key and is updated in place.
ALERT_SQL = """
INSERT INTO alerts (alert_key, txn_id, user_id, rule, severity, risk_score, details,
                    event_time, window_start, window_end)
SELECT v.* FROM (VALUES %s) AS v(alert_key, txn_id, user_id, rule, severity, risk_score,
                                 details, event_time, window_start, window_end)
WHERE v.rule <> 'VELOCITY' OR NOT EXISTS (
    SELECT 1 FROM alerts a
    WHERE a.rule = 'VELOCITY' AND a.user_id = v.user_id AND a.alert_key <> v.alert_key
      AND a.window_start < v.window_end AND a.window_end > v.window_start)
-- A velocity window keeps growing: update its count and score, but keep the payment
-- that first tipped it over (txn_id, event_time) and created_at, so latency stays true.
ON CONFLICT (alert_key) DO UPDATE SET
    severity = EXCLUDED.severity, risk_score = EXCLUDED.risk_score, details = EXCLUDED.details
RETURNING alert_key, txn_id, user_id, rule, severity, risk_score::float8, details::text,
          event_time, window_start, window_end, created_at
"""
ALERT_TEMPLATE = ("(%s, %s, %s, %s, %s, %s::numeric, %s::jsonb, "
                  "%s::timestamptz, %s::timestamptz, %s::timestamptz)")


def _iso(dt):
    return dt.isoformat() if dt else None


def write_alerts(spark: SparkSession, alerts: DataFrame, source: str, batch_id: int) -> None:
    """Alerts are few, so they are collected and written from the driver."""
    write_alert_rows(spark, [r.asDict() for r in alerts.select(*ALERT_COLUMNS).collect()],
                     source, batch_id)


def write_alert_rows(spark: SparkSession, rows: list, source: str, batch_id: int) -> None:
    """Alerts -> Postgres (idempotent upsert, one transaction), then -> Kafka."""
    from psycopg2.extras import execute_values
    if not rows:
        return
    rows = list({r["alert_key"]: r for r in rows}.values())    # a resent message gives a repeat
    velocity = [r for r in rows if r["rule"] == "VELOCITY"]
    rows = [r for r in rows if r["rule"] != "VELOCITY"] + collapse_velocity(velocity)
    values = [(r["alert_key"], r["txn_id"], r["user_id"], r["rule"], r["severity"],
               float(r["risk_score"]), r["details"], utc(r["event_time"]),
               utc(r["window_start"]), utc(r["window_end"])) for r in rows]
    conn = prof.connect()
    try:
        with conn, conn.cursor() as cur:
            written = execute_values(cur, ALERT_SQL, values, template=ALERT_TEMPLATE,
                                     page_size=500, fetch=True)
    finally:
        conn.close()
    if not written:
        return
    messages = []
    for key, txn_id, user_id, rule, sev, risk, details, ev, ws, we, created in written:
        messages.append((user_id, json.dumps({
            "alert_key": key, "txn_id": txn_id, "user_id": user_id, "rule": rule,
            "severity": sev, "risk_score": risk, "details": json.loads(details),
            "event_time": _iso(ev), "window_start": _iso(ws), "window_end": _iso(we),
            "created_at": _iso(created)})))
    (spark.createDataFrame(messages, "key string, value string")
     .write.format("kafka")
     .option("kafka.bootstrap.servers", BOOTSTRAP)
     .option("topic", ALERT_TOPIC)
     .save())
    rules = ", ".join(f"{r}={sum(1 for m in written if m[3] == r)}"
                      for r in sorted({m[3] for m in written}))
    log(f"[{source}] batch {batch_id}: {len(written)} alerts ({rules})")


# ---- user profiles for Rule 2 -------------------------------------------------
PROFILE_SCHEMA = T.StructType([
    T.StructField("user_id", T.StringType()),
    T.StructField("txn_count", T.IntegerType()),
    T.StructField("avg_amount", T.DoubleType()),
    T.StructField("median_amount", T.DoubleType()),
    T.StructField("max_amount", T.DoubleType()),
])


class Profiles:
    """user_profiles is rebuilt inside Postgres every PROFILE_REFRESH_S seconds, by the
    clock or by payment time, whichever passes first. When catching up on a backlog,
    hours of payments go by in seconds, and old profiles would miss spikes. Each
    micro-batch loads only the profiles of its own users, so memory does not grow with
    the total number of users."""

    def __init__(self, spark: SparkSession):
        self.spark, self.refreshed_at, self.newest = spark, 0.0, None

    def for_batch(self, batch: DataFrame) -> DataFrame:
        newest = batch.agg(F.max("event_time")).first()[0]
        if (self.newest is None or time.time() - self.refreshed_at > PROFILE_REFRESH_S
                or (newest - self.newest).total_seconds() > PROFILE_REFRESH_S):
            try:
                log(f"user_profiles rebuilt: {prof.refresh()} users have enough history for AMOUNT_SPIKE")
            except Exception as exc:     # keep the old profiles rather than stop the stream
                log(f"profile refresh failed: {exc}")
            self.refreshed_at, self.newest = time.time(), newest
        users = [r.user_id for r in batch.select("user_id").distinct().collect()]
        return self.spark.createDataFrame(prof.load(users), PROFILE_SCHEMA)


# ---- the job -----------------------------------------------------------------
def build_spark() -> SparkSession:
    spark = (SparkSession.builder.appName("upi-fraud-detector")
             .config("spark.sql.session.timeZone", "UTC")
             # State is split into this many partitions. It is fixed by the first run's
             # checkpoint, so changing it later needs a fresh checkpoint.
             .config("spark.sql.shuffle.partitions", os.getenv("SHUFFLE_PARTITIONS", "2"))
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    ship_package(spark)
    return spark


def ship_package(spark: SparkSession) -> None:
    """Zip the `streaming` package and send it to the executors, so the rule and
    sink functions import there too, without installing anything on the workers."""
    import tempfile
    import zipfile
    pkg = os.path.dirname(os.path.abspath(__file__))
    path = os.path.join(tempfile.mkdtemp(prefix="upi-fraud-"), "streaming.zip")
    with zipfile.ZipFile(path, "w") as zf:
        for name in os.listdir(pkg):
            if name.endswith(".py"):
                zf.write(os.path.join(pkg, name), f"streaming/{name}")
    spark.sparkContext.addPyFile(path)


def load_model():
    model = ml.load()
    if model is None:
        log("no trained model: running the three rules only")
        return None
    conn = prof.connect()
    try:
        ml.allow_rule(conn)
    finally:
        conn.close()
    log(f"model loaded from {ml.MODEL_PATH}: ML_ANOMALY alerts are on")
    return model


def model_alerts(model, batch: DataFrame) -> list:
    """The batch's rows are already in Postgres, next to the history the model needs."""
    ids = [r.txn_id for r in batch.select("txn_id").collect()]
    conn = prof.connect()
    try:
        return ml.score_batch(model, conn, ids)
    finally:
        conn.close()


def main() -> None:
    spark = build_spark()
    profiles = Profiles(spark)
    model = load_model()

    def source() -> DataFrame:
        raw = (spark.readStream.format("kafka")
               .option("kafka.bootstrap.servers", BOOTSTRAP)
               .option("subscribe", TXN_TOPIC)
               .option("startingOffsets", STARTING_OFFSETS)
               .option("maxOffsetsPerTrigger", MAX_OFFSETS)
               .load())
        return parse_transactions(raw)

    def on_transactions(batch: DataFrame, batch_id: int) -> None:
        batch.persist()
        try:
            if batch.isEmpty():
                return
            batch.foreachPartition(write_txn_partition)     # rows first, then their alerts
            write_alerts(spark, spike_alerts(batch, profiles.for_batch(batch)), "transactions", batch_id)
            if model is not None:
                write_alert_rows(spark, model_alerts(model, batch), "model", batch_id)
        finally:
            batch.unpersist()

    def alert_sink(name):
        return lambda batch, batch_id: write_alerts(spark, batch, name, batch_id)

    def checkpoint(name):
        return os.path.join(CHECKPOINT_DIR, name)

    queries = [
        source().writeStream.queryName("transactions")
        .foreachBatch(on_transactions)
        .option("checkpointLocation", checkpoint("transactions"))
        .trigger(processingTime=TRIGGER).start(),

        velocity_alerts(source().withWatermark("event_time", WATERMARK))
        .writeStream.queryName("velocity").outputMode("update")
        .foreachBatch(alert_sink("velocity"))
        .option("checkpointLocation", checkpoint("velocity"))
        .trigger(processingTime=TRIGGER).start(),

        travel_alerts(source().withWatermark("event_time", WATERMARK))
        .writeStream.queryName("travel").outputMode("append")
        .foreachBatch(alert_sink("travel"))
        .option("checkpointLocation", checkpoint("travel"))
        .trigger(processingTime=TRIGGER).start(),
    ]
    log(f"fraud detector running: {BOOTSTRAP}/{TXN_TOPIC} -> postgres {prof.PG['host']}"
        f":{prof.PG['port']}/{prof.PG['dbname']} + {ALERT_TOPIC}; trigger={TRIGGER}, "
        f"watermark={WATERMARK}, checkpoints={os.path.abspath(CHECKPOINT_DIR)}")
    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        log("stopping")
    finally:
        failed = [q for q in queries if q.exception()]
        for q in queries:
            q.stop()
        for q in failed:
            log(f"query {q.name} failed: {q.exception()}")
        if failed:
            sys.exit(1)


if __name__ == "__main__":
    main()
