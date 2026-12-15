# upi-fraud-stream

Real-time fraud detection on simulated UPI payments: a generator publishes
transactions to Kafka, Spark Structured Streaming applies fraud rules, and
results land in Postgres for a dashboard.

```
generator/ -> Kafka topic upi.transactions -> streaming/ (PySpark) -> Postgres (storage/) -> dashboard/
                                                        \-> Kafka topic upi.alerts
```

## Layout

| Folder | Purpose |
|---|---|
| `generator/` | Python producer that simulates UPI transactions (normal and fraudulent) |
| `streaming/` | PySpark Structured Streaming job: reads Kafka, scores, writes alerts |
| `storage/` | Postgres schema (`init.sql`: `transactions`, `alerts`) |
| `dashboard/` | Dashboard over the Postgres tables |
| `tests/` | Unit tests |

## Local stack

The broker is **Redpanda**, which speaks the Kafka protocol. All code uses
standard Kafka clients (`kafka-python` / `confluent-kafka`, Spark's Kafka
source), so it runs unchanged against Apache Kafka.

| Service | URL / address |
|---|---|
| Kafka API (from host) | `localhost:19092` |
| Kafka API (from containers) | `redpanda:9092` |
| Redpanda Console | http://localhost:8080 |
| Postgres | `localhost:5432`, db `upi_fraud` |
| Spark master UI (optional) | http://localhost:8090 |

```bash
cp .env.example .env
docker compose up -d                    # Redpanda, Console, Postgres; topics are created automatically
docker compose --profile spark up -d    # also start the Spark master and worker
docker compose ps
```

Topics: `upi.transactions` (3 partitions) and `upi.alerts` (1 partition).

### Running the generator

```bash
python -m venv .venv
.venv/Scripts/python -m pip install -r generator/requirements.txt   # Linux/WSL: .venv/bin/python
.venv/Scripts/python generator/producer.py                # sends to upi.transactions until Ctrl+C
.venv/Scripts/python generator/producer.py --dry-run -n 20  # print JSON, no Kafka
```

About 1.5% of messages are planted fraud (`burst`, `spike`, `impossible_travel`),
labelled by `is_fraud_injected` and `fraud_type`. These are the answer key for
scoring the detector, which must never read them. `--help` lists all options.

### Running the Spark job

**Option A, in the compose Spark cluster:**

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.postgresql:postgresql:42.7.4 \
  /opt/app/streaming/<job>.py
```

Inside containers use `redpanda:9092` and `postgres:5432`.

**Option B, PySpark locally in WSL2** (lighter; skip the `spark` profile):

```bash
pip install pyspark==3.5.3
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.postgresql:postgresql:42.7.4 \
  streaming/<job>.py
```

From WSL2 use `localhost:19092` and `localhost:5432` (Docker Desktop forwards them).

### Resetting

```bash
docker compose down -v   # drops volumes: Kafka data and Postgres tables (init.sql re-runs next start)
```
