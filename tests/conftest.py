import os
import sys
from datetime import datetime, timedelta

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

T0 = datetime(2026, 1, 1, 12, 0, 0)


@pytest.fixture(scope="session")
def spark():
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[1]").appName("tests")
         .config("spark.sql.shuffle.partitions", "1")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.ui.enabled", "false")
         .config("spark.driver.memory", "512m")
         .getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


def txn(txn_id, user_id="U1", seconds=0, amount=100.0, city="Mumbai", **kw):
    """A hand-made, already parsed transaction row; `seconds` is the offset from T0."""
    row = {"txn_id": txn_id, "user_id": user_id, "amount": float(amount), "payee_id": "P1",
           "city": city, "device_id": "D1", "channel": "UPI", "is_fraud_injected": False,
           "fraud_type": None, "event_time": T0 + timedelta(seconds=seconds)}
    row.update(kw)
    return row


@pytest.fixture
def make_txns(spark):
    from pyspark.sql import types as T

    schema = T.StructType([
        T.StructField("txn_id", T.StringType()), T.StructField("user_id", T.StringType()),
        T.StructField("amount", T.DoubleType()), T.StructField("payee_id", T.StringType()),
        T.StructField("city", T.StringType()), T.StructField("device_id", T.StringType()),
        T.StructField("channel", T.StringType()),
        T.StructField("is_fraud_injected", T.BooleanType()), T.StructField("fraud_type", T.StringType()),
        T.StructField("event_time", T.TimestampType()),
    ])

    def _make(rows):
        return spark.createDataFrame(rows, schema)
    return _make
