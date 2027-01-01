"""The real streaming code path (watermark, state across micro-batches), with a
file source instead of Kafka, so it runs without any containers."""
import itertools
import json
import os
from datetime import timedelta

import pytest

pytest.importorskip("pyspark")

from conftest import T0  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from streaming.rules import TXN_SCHEMA, travel_alerts, velocity_alerts  # noqa: E402


_MTIME = itertools.count(1_700_000_000, 10)


def _write_batch(path, name, rows):
    """Write one file. The file source reads files in order of modification time,
    so give each its own, seconds apart (files written in the same millisecond
    could otherwise be read in any order)."""
    f = path / f"{name}.json"
    f.write_text("".join(json.dumps(r) + "\n" for r in rows))
    t = next(_MTIME)
    os.utime(f, (t, t))


def _row(txn_id, seconds, city="Mumbai", user="U1"):
    return {"txn_id": txn_id, "user_id": user, "amount": 100.0, "payee_id": "P1", "city": city,
            "timestamp": (T0 + timedelta(seconds=seconds)).isoformat() + "+00:00",
            "device_id": "D1", "channel": "UPI", "is_fraud_injected": False, "fraud_type": None}


def _stream(spark, src):
    # one file = one micro-batch
    return (spark.readStream.schema(TXN_SCHEMA).option("maxFilesPerTrigger", 1).json(str(src))
            .withColumn("event_time", F.to_timestamp("timestamp"))
            .withWatermark("event_time", "2 minutes"))


def _run(df, name, mode, checkpoint):
    q = (df.writeStream.format("memory").queryName(name).outputMode(mode)
         .option("checkpointLocation", str(checkpoint)).trigger(availableNow=True).start())
    q.awaitTermination(180)
    return df.sparkSession.sql(f"SELECT * FROM {name}").collect()


def test_travel_state_spans_micro_batches(spark, tmp_path):
    src = tmp_path / "in"
    src.mkdir()
    _write_batch(src, "b1", [_row("a", 0, "Mumbai"), _row("x", 0, "Pune", user="U2")])
    _write_batch(src, "b2", [_row("b", 120, "Delhi"), _row("c", 240, "Mumbai"),
                             _row("y", 60, "Pune", user="U2")])
    rows = _run(travel_alerts(_stream(spark, src)), "travel_out", "append", tmp_path / "cp1")
    assert [r.txn_id for r in rows] == ["b"]
    assert json.loads(rows[0].details)["from_city"] == "Mumbai"


def test_velocity_streaming_and_late_data_dropped(spark, tmp_path):
    src = tmp_path / "in"
    src.mkdir()
    _write_batch(src, "b1", [_row(f"t{i}", i * 5) for i in range(6)])          # burst at T0
    _write_batch(src, "b2", [_row("later", 600, user="U9")])                    # watermark -> T0+8 min
    # Spark drops late rows against the watermark of the *previous* micro-batch,
    # so the new watermark only takes effect one batch later.
    _write_batch(src, "b3", [_row("later2", 610, user="U9")])
    # 6 payments by U3 at T0: older than the watermark now, so dropped with no alert
    _write_batch(src, "b4", [_row(f"late{i}", i, user="U3") for i in range(6)])
    rows = _run(velocity_alerts(_stream(spark, src)), "vel_out", "update", tmp_path / "cp2")
    assert {r.user_id for r in rows} == {"U1"}


def _run_collect(df, mode, checkpoint):
    """Like _run, but through foreachBatch (as the real job does): unlike the
    memory sink, it can restart from a checkpoint."""
    out = []
    q = (df.writeStream.outputMode(mode)
         .foreachBatch(lambda batch, _id: out.extend(batch.collect()))
         .option("checkpointLocation", str(checkpoint)).trigger(availableNow=True).start())
    q.awaitTermination(180)
    return out


def test_restart_from_checkpoint_does_not_reprocess(spark, tmp_path):
    """A second run on the same checkpoint reads only the new file, and gets the
    users' state back from the checkpoint."""
    src, cp = tmp_path / "in", tmp_path / "cp3"
    src.mkdir()
    _write_batch(src, "b1", [_row("a", 0, "Mumbai")])
    _write_batch(src, "b2", [_row("b", 60, "Kolkata")])
    first = _run_collect(travel_alerts(_stream(spark, src)), "append", cp)
    assert [r.txn_id for r in first] == ["b"]
    # "restart": a new query on the same checkpoint
    _write_batch(src, "b3", [_row("c", 120, "Guwahati")])
    second = _run_collect(travel_alerts(_stream(spark, src)), "append", cp)
    # a and b are not read again; c is checked against Mumbai, the state from run 1
    assert [(r.txn_id, json.loads(r.details)["from_city"]) for r in second] == [("c", "Mumbai")]


def test_profiles_are_rebuilt_by_payment_time_too(make_txns, monkeypatch):
    """Catching up on a backlog: an hour of payments can pass within one real minute."""
    from conftest import txn
    from streaming import fraud_detector as fd
    rebuilt = []
    monkeypatch.setattr(fd.prof, "refresh", lambda: rebuilt.append(1) or 0)
    monkeypatch.setattr(fd.prof, "load", lambda users: [])
    profiles = fd.Profiles(make_txns([txn("x")]).sparkSession)
    counts = []
    for seconds in (0, 30, 3600, 3630):
        profiles.for_batch(make_txns([txn("t", seconds=seconds)]))
        counts.append(len(rebuilt))
    assert counts == [1, 1, 2, 2]
