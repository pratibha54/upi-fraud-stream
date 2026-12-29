"""The three fraud rules. They work on both batch and streaming DataFrames, so
tests can run them on small hand-made data.

  Rule 1  VELOCITY           more than 5 payments by one user in a 1-minute sliding window
  Rule 2  AMOUNT_SPIKE       amount far above the user's usual spend (user_profiles in Postgres)
  Rule 3  IMPOSSIBLE_TRAVEL  two payments in cities too far apart for the time between them

Every rule returns rows in the same shape (ALERT_COLUMNS), so one sink writes them all.
No rule reads is_fraud_injected or fraud_type: detector_view() drops them first.
"""
from __future__ import annotations

from typing import Iterator, List, Optional

import pandas as pd
from pyspark.sql import Column, DataFrame, functions as F, types as T

from streaming.geo import distance_km

# ---- tunables ----------------------------------------------------------------
VELOCITY_WINDOW = "1 minute"
VELOCITY_SLIDE = "10 seconds"
VELOCITY_THRESHOLD = 5           # alert when count > 5
SPIKE_MULTIPLIER = 10.0          # amount > 10x the user's median ...
SPIKE_MIN_HISTORY = 5            # ... once the profile has at least 5 payments
TRAVEL_MAX_KMH = 900.0           # faster than an airliner = impossible
TRAVEL_STATE_TTL_MS = 60 * 60 * 1000   # forget a user's location after 1 h of event time

ANSWER_KEY = ["is_fraud_injected", "fraud_type"]

TXN_SCHEMA = T.StructType([
    T.StructField("txn_id", T.StringType()),
    T.StructField("user_id", T.StringType()),
    T.StructField("amount", T.DoubleType()),
    T.StructField("payee_id", T.StringType()),
    T.StructField("city", T.StringType()),
    T.StructField("timestamp", T.StringType()),
    T.StructField("device_id", T.StringType()),
    T.StructField("channel", T.StringType()),
    T.StructField("is_fraud_injected", T.BooleanType()),
    T.StructField("fraud_type", T.StringType()),
])

ALERT_COLUMNS = ["alert_key", "txn_id", "user_id", "rule", "severity", "risk_score",
                 "details", "event_time", "window_start", "window_end"]


# ---- parsing -------------------------------------------------------------------
def parse_transactions(kafka_df: DataFrame) -> DataFrame:
    """Kafka rows (binary value) -> typed transaction columns plus event_time.

    Messages that fail to parse, or that would break a table constraint, are dropped
    here. Otherwise one bad message would fail its micro-batch on every retry.
    """
    return (kafka_df
            .select(F.from_json(F.col("value").cast("string"), TXN_SCHEMA).alias("t"))
            .select("t.*")
            .withColumn("event_time", F.to_timestamp("timestamp"))
            .drop("timestamp")
            .where(F.col("txn_id").isNotNull() & F.col("user_id").isNotNull()
                   & F.col("event_time").isNotNull() & (F.col("amount") > 0)
                   & F.col("payee_id").isNotNull() & F.col("city").isNotNull()
                   & F.col("device_id").isNotNull() & F.col("channel").isin("UPI", "card")
                   & (F.col("fraud_type").isNull()
                      | F.col("fraud_type").isin("burst", "spike", "impossible_travel"))))


def detector_view(txns: DataFrame) -> DataFrame:
    """The transaction columns the rules may see: everything but the answer key."""
    return txns.drop(*ANSWER_KEY)


def severity(risk: Column) -> Column:
    return (F.when(risk >= 0.8, "HIGH").when(risk >= 0.5, "MEDIUM").otherwise("LOW"))


def _no_window() -> List[Column]:
    return [F.lit(None).cast("timestamp").alias("window_start"),
            F.lit(None).cast("timestamp").alias("window_end")]


# ---- Rule 1: velocity ----------------------------------------------------------
def velocity_alerts(txns: DataFrame, threshold: int = VELOCITY_THRESHOLD) -> DataFrame:
    """1-minute window sliding every 10 s, per user. When streaming, call
    withWatermark on `txns` first, so the state of old windows gets dropped."""
    w = (detector_view(txns)
         .groupBy(F.window("event_time", VELOCITY_WINDOW, VELOCITY_SLIDE), "user_id")
         .agg(F.count("*").alias("txn_count"),
              F.round(F.sum("amount"), 2).alias("total_amount"),
              F.approx_count_distinct("payee_id").alias("payees"),
              F.max("event_time").alias("last_event_time"),
              F.max_by("txn_id", "event_time").alias("last_txn_id"))
         .where(F.col("txn_count") > threshold)
         .withColumn("risk", F.least(F.lit(1.0), 0.5 + 0.1 * (F.col("txn_count") - threshold))))
    return w.select(
        F.concat_ws(":", F.lit("VELOCITY"), "user_id",
                    F.date_format("window.start", "yyyy-MM-dd'T'HH:mm:ss")).alias("alert_key"),
        F.col("last_txn_id").alias("txn_id"),
        "user_id",
        F.lit("VELOCITY").alias("rule"),
        severity(F.col("risk")).alias("severity"),
        F.round("risk", 3).alias("risk_score"),
        F.to_json(F.struct("txn_count", "total_amount", "payees")).alias("details"),
        F.col("last_event_time").alias("event_time"),
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"))


def collapse_velocity(rows: list) -> list:
    """With sliding windows, one burst fills up to six overlapping windows. Keep
    only the earliest window per user from each run of overlapping windows, so a
    burst gives one alert. `rows` are dicts with ALERT_COLUMNS."""
    kept, last_end = [], {}
    for r in sorted(rows, key=lambda r: (r["user_id"], r["window_start"])):
        end = last_end.get(r["user_id"])
        if end is not None and r["window_start"] < end:
            continue
        kept.append(r)
        last_end[r["user_id"]] = r["window_end"]
    return kept


# ---- Rule 2: amount spike ------------------------------------------------------
def spike_alerts(txns: DataFrame, profiles: DataFrame,
                 multiplier: float = SPIKE_MULTIPLIER,
                 min_history: int = SPIKE_MIN_HISTORY) -> DataFrame:
    """Join each payment with its user's profile and flag amounts far above their
    usual spend. It compares against the median, not the average: one past fraud
    payment of 40x can double a user's average, but it barely moves the median."""
    p = (profiles
         .where(F.col("txn_count") >= min_history)
         .select("user_id",
                 F.col("median_amount").cast("double").alias("median_amount"),
                 F.col("avg_amount").cast("double").alias("avg_amount")))
    ratio = F.col("amount") / F.col("median_amount")
    return (detector_view(txns)
            .join(F.broadcast(p), "user_id")
            .where(F.col("amount") > F.col("median_amount") * multiplier)
            .withColumn("ratio", F.round(ratio, 1))
            .withColumn("risk", F.least(F.lit(1.0), 0.4 + F.col("ratio") / 100))
            .select(
                F.concat(F.lit("AMOUNT_SPIKE:"), "txn_id").alias("alert_key"),
                "txn_id", "user_id",
                F.lit("AMOUNT_SPIKE").alias("rule"),
                severity(F.col("risk")).alias("severity"),
                F.round("risk", 3).alias("risk_score"),
                F.to_json(F.struct("amount", "ratio", "median_amount", "avg_amount")).alias("details"),
                "event_time", *_no_window()))


# ---- Rule 3: impossible travel -------------------------------------------------
TRAVEL_STATE_SCHEMA = T.StructType([
    T.StructField("city", T.StringType()),
    T.StructField("ts", T.DoubleType()),
    T.StructField("pending_city", T.StringType()),
])
TRAVEL_OUT_SCHEMA = T.StructType([
    T.StructField("txn_id", T.StringType()),
    T.StructField("user_id", T.StringType()),
    T.StructField("city", T.StringType()),
    T.StructField("event_time", T.TimestampType()),
    T.StructField("from_city", T.StringType()),
    T.StructField("km", T.DoubleType()),
    T.StructField("minutes", T.DoubleType()),
    T.StructField("speed_kmh", T.DoubleType()),
    T.StructField("risk_score", T.DoubleType()),
])


def detect_travel(events: list, state: Optional[dict], max_kmh: float = TRAVEL_MAX_KMH):
    """The core of Rule 3, as a pure function.

    events: dicts with txn_id, ts (unix seconds), city
    state:  {"city", "ts", "pending_city"} or None
    returns (alerts, new_state)

    After an alert, the user's known city stays the old one, so their next normal
    payment at home is not flagged too. If the next payment is again in the new
    city, we accept that the user really moved there.
    """
    alerts = []
    st = dict(state) if state else None
    for ev in sorted(events, key=lambda e: e["ts"]):
        if st is None:
            st = {"city": ev["city"], "ts": ev["ts"], "pending_city": None}
            continue
        if ev["city"] == st["city"]:
            st["ts"], st["pending_city"] = max(st["ts"], ev["ts"]), None
            continue
        if ev["city"] == st["pending_city"]:
            st = {"city": ev["city"], "ts": ev["ts"], "pending_city": None}
            continue
        km = distance_km(st["city"], ev["city"])
        if km is None:              # unknown city: no distance to check
            continue
        minutes = abs(ev["ts"] - st["ts"]) / 60.0
        speed = km / max(minutes / 60.0, 1 / 3600.0)
        if speed > max_kmh:
            alerts.append({**ev, "from_city": st["city"], "km": round(km, 1),
                           "minutes": round(minutes, 2), "speed_kmh": round(speed),
                           "risk_score": round(min(1.0, 0.6 + speed / 25000.0), 3)})
            st["pending_city"] = ev["city"]
        else:
            st = {"city": ev["city"], "ts": ev["ts"], "pending_city": None}
    return alerts, st


def travel_state_fn(key, pdfs: Iterator[pd.DataFrame], state) -> Iterator[pd.DataFrame]:
    """applyInPandasWithState: for each user_id, keep (last city, time) across micro-batches."""
    if state.hasTimedOut:           # no payments from this user for a long while: free the memory
        state.remove()
        return
    current = None
    if state.exists:
        city, ts, pending = state.get
        current = {"city": city, "ts": ts, "pending_city": pending}
    events = []
    for pdf in pdfs:
        for row in pdf[["txn_id", "event_time", "city"]].itertuples(index=False):
            events.append({"txn_id": row.txn_id, "ts": pd.Timestamp(row.event_time).timestamp(),
                           "city": row.city})
    alerts, new = detect_travel(events, current)
    state.update((new["city"], float(new["ts"]), new["pending_city"]))
    state.setTimeoutTimestamp(int(new["ts"] * 1000) + TRAVEL_STATE_TTL_MS)
    if alerts:
        out = pd.DataFrame(alerts)
        out["user_id"] = key[0]
        out["event_time"] = pd.to_datetime(out["ts"], unit="s")
        yield out[[f.name for f in TRAVEL_OUT_SCHEMA.fields]]


def travel_alerts(watermarked_txns: DataFrame) -> DataFrame:
    """Streaming only: needs a watermark on event_time, for the state timeout."""
    from pyspark.sql.streaming.state import GroupStateTimeout
    raw = (detector_view(watermarked_txns)
           .select("user_id", "txn_id", "event_time", "city")
           .groupBy("user_id")
           .applyInPandasWithState(travel_state_fn, TRAVEL_OUT_SCHEMA, TRAVEL_STATE_SCHEMA,
                                   "append", GroupStateTimeout.EventTimeTimeout))
    return travel_to_alerts(raw)


def travel_to_alerts(raw: DataFrame) -> DataFrame:
    return raw.select(
        F.concat(F.lit("IMPOSSIBLE_TRAVEL:"), "txn_id").alias("alert_key"),
        "txn_id", "user_id",
        F.lit("IMPOSSIBLE_TRAVEL").alias("rule"),
        severity(F.col("risk_score")).alias("severity"),
        "risk_score",
        F.to_json(F.struct("from_city", F.col("city").alias("to_city"), "km", "minutes",
                           "speed_kmh")).alias("details"),
        "event_time", *_no_window())
