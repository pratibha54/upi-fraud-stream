"""Real-time fraud detection with PySpark Structured Streaming.

Reads JSON payments from Kafka (upi.transactions) and runs three streaming
queries, each with its own checkpoint:

  transactions  every payment -> Postgres `transactions`; Rule 2, amount
                spike, by joining each payment to `user_profiles`, which
                this query keeps up to date
  velocity      Rule 1: 1-minute windows sliding every 30 s, per user;
                more than 5 payments -> alert
  travel        Rule 3: each user's last city and time kept in state;
                a different city within 30 minutes -> alert

Alerts go to the Postgres `alerts` table and then to the Kafka topic
upi.alerts. Rule thresholds and risk scores are in rules.py.

No loss, no duplicates after a crash:
  * Each query's checkpoint records which Kafka offsets it has finished.
    On restart Spark replays only the micro-batch that was in progress.
  * A replayed batch is harmless: transactions are keyed by txn_id, alerts
    by alert_key, and every insert is ON CONFLICT. user_profiles only
    counts payments that were newly inserted, in the same database
    transaction, so a replay can't count a payment twice.
  * Kafka alerts use an outbox: an alert is first stored with
    published = false, then sent, then marked published. A crash before
    the send means it is sent on the next batch. A crash between send and
    mark means it is sent twice: Kafka delivery is at-least-once, so
    consumers should drop repeats by alert_key.

The is_fraud_injected and fraud_type fields are stored for scoring
afterwards. No rule reads them.

Run it with docker compose (see the README):
    docker compose --profile detector up -d --build fraud-detector
"""
import json
import os
from datetime import timezone

import pandas as pd
import psycopg2
from psycopg2.extras import Json, execute_values
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming.state import GroupStateTimeout
from pyspark.sql.types import (BooleanType, DoubleType, StringType,
                               StructField, StructType)

import rules

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "redpanda:9092")
TXN_TOPIC = os.getenv("KAFKA_TOPIC", "upi.transactions")
ALERTS_TOPIC = os.getenv("ALERTS_TOPIC", "upi.alerts")
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/opt/app/checkpoints")
TRIGGER = os.getenv("TRIGGER_INTERVAL", "10 seconds")
WATERMARK = os.getenv("WATERMARK_DELAY", "2 minutes")

PG = {
    "host": os.getenv("POSTGRES_HOST", "postgres"),
    "port": int(os.getenv("POSTGRES_PORT", "5432")),
    "dbname": os.getenv("POSTGRES_DB", "upi_fraud"),
    "user": os.getenv("POSTGRES_USER", "upi"),
    "password": os.getenv("POSTGRES_PASSWORD", "upi_local_only"),
}
JDBC_URL = "jdbc:postgresql://{host}:{port}/{dbname}".format(**PG)
JDBC_PROPS = {"user": PG["user"], "password": PG["password"],
              "driver": "org.postgresql.Driver"}

# The message as the generator sends it. "timestamp" stays a string here
# and becomes event_time below.
TXN_SCHEMA = StructType([
    StructField("txn_id", StringType()),
    StructField("user_id", StringType()),
    StructField("amount", DoubleType()),
    StructField("payee_id", StringType()),
    StructField("city", StringType()),
    StructField("timestamp", StringType()),
    StructField("device_id", StringType()),
    StructField("channel", StringType()),
    StructField("is_fraud_injected", BooleanType()),
    StructField("fraud_type", StringType()),
])

TRAVEL_OUT = ("user_id string, txn_id string, event_time timestamp, "
              "prev_city string, city string, gap_seconds double")
TRAVEL_STATE = "last_city string, last_time timestamp"

spark = None  # set in main(); used inside the foreachBatch functions


# ---- Postgres helpers -------------------------------------------------------

def pg_connect():
    return psycopg2.connect(**PG)


def utc(dt):
    """Spark hands back naive datetimes in UTC (session and TZ are UTC)."""
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt


def make_alert(key, rule, user_id, score, details, txn_id=None,
               window_start=None, window_end=None):
    return (key, rule, user_id, txn_id, score, rules.severity(score),
            Json(details), window_start, window_end)


def save_alerts(cur, alerts, update_on_conflict=False):
    if not alerts:
        return
    # Velocity alerts grow as more payments land in the same window, so
    # they are updated; the others never change once written.
    on_conflict = ("DO UPDATE SET risk_score = EXCLUDED.risk_score, "
                   "severity = EXCLUDED.severity, details = EXCLUDED.details"
                   if update_on_conflict else "DO NOTHING")
    execute_values(cur, """
        INSERT INTO alerts (alert_key, rule, user_id, txn_id, risk_score,
                            severity, details, window_start, window_end)
        VALUES %s ON CONFLICT (alert_key) """ + on_conflict, alerts)


def publish_pending():
    """Outbox: send unpublished alerts to Kafka, then mark them published.

    FOR UPDATE SKIP LOCKED stops two queries from sending the same alerts
    when their batches finish at the same moment."""
    conn = pg_connect()
    try:
        with conn, conn.cursor() as cur:
            cur.execute("""
                SELECT alert_id, alert_key, rule, user_id, txn_id, risk_score,
                       severity, details, window_start, window_end, created_at
                FROM alerts WHERE NOT published
                ORDER BY alert_id LIMIT 1000
                FOR UPDATE SKIP LOCKED""")
            rows = cur.fetchall()
            if not rows:
                return
            cols = [d[0] for d in cur.description]
            messages = []
            for row in rows:
                alert = dict(zip(cols, row))
                messages.append((alert["user_id"], json.dumps(alert, default=str)))
            (spark.createDataFrame(messages, "key string, value string")
                  .write.format("kafka")
                  .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
                  .option("topic", ALERTS_TOPIC)
                  .save())
            cur.execute("UPDATE alerts SET published = true "
                        "WHERE alert_id = ANY(%s)", ([r[0] for r in rows],))
    finally:
        conn.close()


# ---- Query 1: all transactions + Rule 2 (amount spike) ---------------------

def process_transactions(batch_df, batch_id):
    if batch_df.isEmpty():
        return
    # Stream-static join: user_profiles is re-read from Postgres every
    # micro-batch, so it always reflects the previous batches.
    profiles = (spark.read.jdbc(JDBC_URL, "user_profiles", properties=JDBC_PROPS)
                     .select("user_id", "avg_amount", "txn_count"))
    rows = batch_df.join(profiles, "user_id", "left").collect()

    txn_values, spikes = [], {}
    for r in rows:
        txn_values.append((r.txn_id, r.user_id, r.amount, r.payee_id, r.city,
                           utc(r.event_time), r.device_id, r.channel,
                           bool(r.is_fraud_injected), r.fraud_type))
        avg = float(r.avg_amount) if r.avg_amount is not None else None
        if rules.is_spike(r.amount, avg, r.txn_count):
            ratio = r.amount / avg
            spikes[r.txn_id] = make_alert(
                "spike:" + r.txn_id, "AMOUNT_SPIKE", r.user_id,
                rules.spike_score(ratio),
                {"amount": r.amount, "user_avg": round(avg, 2),
                 "ratio": round(ratio, 1), "history": r.txn_count},
                txn_id=r.txn_id)

    conn = pg_connect()
    try:
        with conn, conn.cursor() as cur:  # one database transaction
            new_ids = {row[0] for row in execute_values(cur, """
                INSERT INTO transactions (txn_id, user_id, amount, payee_id, city,
                    event_time, device_id, channel, is_fraud_injected, fraud_type)
                VALUES %s ON CONFLICT (txn_id) DO NOTHING RETURNING txn_id""",
                txn_values, fetch=True)}

            # Profiles learn only from new payments that weren't flagged.
            batch = {}
            for t in txn_values:
                if t[0] in new_ids and t[0] not in spikes:
                    total, n = batch.get(t[1], (0.0, 0))
                    batch[t[1]] = (total + t[2], n + 1)
            if batch:
                execute_values(cur, """
                    INSERT INTO user_profiles (user_id, txn_count, avg_amount)
                    VALUES %s ON CONFLICT (user_id) DO UPDATE SET
                        avg_amount = (user_profiles.avg_amount * user_profiles.txn_count
                                      + EXCLUDED.avg_amount * EXCLUDED.txn_count)
                                     / (user_profiles.txn_count + EXCLUDED.txn_count),
                        txn_count = user_profiles.txn_count + EXCLUDED.txn_count,
                        updated_at = now()""",
                    [(u, n, total / n) for u, (total, n) in batch.items()])

            save_alerts(cur, [a for tid, a in spikes.items() if tid in new_ids])
    finally:
        conn.close()
    publish_pending()


# ---- Query 2: Rule 1 (velocity) ---------------------------------------------

def write_velocity(batch_df, batch_id):
    alerts = []
    for r in batch_df.collect():
        start, end = utc(r.window.start), utc(r.window.end)
        alerts.append(make_alert(
            "velocity:{}:{}".format(r.user_id, start.isoformat()), "VELOCITY",
            r.user_id, rules.velocity_score(r.txn_count),
            {"txn_count": r.txn_count, "window": rules.VELOCITY_WINDOW},
            window_start=start, window_end=end))
    if not alerts:
        return
    conn = pg_connect()
    try:
        with conn, conn.cursor() as cur:
            save_alerts(cur, alerts, update_on_conflict=True)
    finally:
        conn.close()
    publish_pending()


# ---- Query 3: Rule 3 (impossible travel) ------------------------------------

def detect_travel(key, pdfs, state):
    """Runs once per user per micro-batch, with that user's new payments.
    State holds the user's last trusted city and time."""
    if state.hasTimedOut:  # no payments for TRAVEL_WINDOW: forget the user
        state.remove()
        return

    last_city, last_time = state.get if state.exists else (None, None)
    events = []
    for pdf in pdfs:
        events.extend(zip(pdf["txn_id"],
                          (t.to_pydatetime() for t in pdf["event_time"]),
                          pdf["city"]))
    alerts, last_city, last_time = rules.find_travel(last_city, last_time, events)

    state.update((last_city, last_time))
    # Drop the state once the watermark passes last_time + TRAVEL_WINDOW:
    # after that no new payment could be within the window. This keeps
    # state from growing with every user ever seen.
    expire_ms = (int(utc(last_time).timestamp() * 1000)
                 + rules.TRAVEL_WINDOW_SECONDS * 1000)
    state.setTimeoutTimestamp(max(expire_ms, state.getCurrentWatermarkMs() + 1))

    if alerts:
        yield pd.DataFrame([dict(a, user_id=key[0]) for a in alerts],
                           columns=["user_id", "txn_id", "event_time",
                                    "prev_city", "city", "gap_seconds"])


def write_travel(batch_df, batch_id):
    alerts = [make_alert(
        "travel:" + r.txn_id, "IMPOSSIBLE_TRAVEL", r.user_id,
        rules.travel_score(r.gap_seconds),
        {"from_city": r.prev_city, "to_city": r.city,
         "minutes_apart": round(r.gap_seconds / 60, 1)},
        txn_id=r.txn_id) for r in batch_df.collect()]
    if not alerts:
        return
    conn = pg_connect()
    try:
        with conn, conn.cursor() as cur:
            save_alerts(cur, alerts)
    finally:
        conn.close()
    publish_pending()


# ---- Wiring -----------------------------------------------------------------

def main():
    global spark
    spark = (SparkSession.builder.appName("upi-fraud-detector")
             # Fixed once a checkpoint exists: changing it later means
             # deleting the checkpoints. 200 (the default) is far too many
             # for one small machine.
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    spark.sparkContext.addPyFile(os.path.join(os.path.dirname(__file__), "rules.py"))

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
           .option("subscribe", TXN_TOPIC)
           .option("startingOffsets", "earliest")  # first run only; then the checkpoint decides
           .option("maxOffsetsPerTrigger", 5000)  # cap batch size after downtime
           .load())

    txns = (raw.select(F.from_json(F.col("value").cast("string"), TXN_SCHEMA).alias("t"))
               .select("t.*")
               .withColumn("event_time", F.to_timestamp("timestamp"))
               .drop("timestamp")
               .where(F.col("txn_id").isNotNull() & F.col("event_time").isNotNull()))

    def start(df, name, fn, mode="append"):
        return (df.writeStream.queryName(name).outputMode(mode)
                  .foreachBatch(fn)
                  .option("checkpointLocation", os.path.join(CHECKPOINT_DIR, name))
                  .trigger(processingTime=TRIGGER)
                  .start())

    # Query 1 has no watermark: every payment is stored, however late.
    start(txns, "transactions", process_transactions)

    # Watermark = latest event time seen minus WATERMARK. Windows and state
    # older than it are finalised and dropped, and events older than it are
    # ignored by these two queries.
    watermarked = txns.withWatermark("event_time", WATERMARK)

    velocity = (watermarked
                .groupBy(F.window("event_time", rules.VELOCITY_WINDOW,
                                  rules.VELOCITY_SLIDE), "user_id")
                .agg(F.count(F.lit(1)).alias("txn_count"))
                .where(F.col("txn_count") > rules.VELOCITY_MAX))
    # update mode: alert as soon as a window crosses the limit, without
    # waiting for the window to close.
    start(velocity, "velocity", write_velocity, mode="update")

    travel = (watermarked.groupBy("user_id")
              .applyInPandasWithState(detect_travel, TRAVEL_OUT, TRAVEL_STATE,
                                      "append", GroupStateTimeout.EventTimeTimeout))
    start(travel, "travel", write_travel)

    print("fraud detector running: {} -> Postgres + {}".format(TXN_TOPIC, ALERTS_TOPIC),
          flush=True)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
