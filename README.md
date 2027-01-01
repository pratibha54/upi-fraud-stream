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
| `streaming/` | PySpark Structured Streaming job (`fraud_detector.py`), the rules (`rules.py`), user profiles, scoring |
| `storage/` | Postgres schema (`init.sql`: `transactions`, `user_profiles`, `alerts`) |
| `dashboard/` | Streamlit dashboard (`app.py`) and its Postgres queries (`queries.py`) |
| `tests/` | Unit tests |

## Local stack

The broker is **Redpanda**, which speaks the Kafka protocol. All code uses
standard Kafka clients (`kafka-python`, Spark's Kafka
source), so it runs unchanged against Apache Kafka.

| Service | URL / address |
|---|---|
| Kafka API (from host) | `localhost:19092` |
| Kafka API (from containers) | `redpanda:9092` |
| Redpanda Console | http://localhost:8080 |
| Postgres | `localhost:5432`, db `upi_fraud` |
| Dashboard (`--profile dashboard`) | http://localhost:8501 |
| Spark UI (detector) | http://localhost:4040 |
| Spark master UI (`--profile cluster`) | http://localhost:8090 |

```bash
cp .env.example .env
docker compose up -d                    # Redpanda, Console, Postgres; topics are created automatically
docker compose --profile spark up -d    # also start the fraud detector (see below)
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

### Running the fraud detector

`streaming/fraud_detector.py` runs three Structured Streaming queries over
`upi.transactions`:

| Query | Rule | How |
|---|---|---|
| `transactions` | `AMOUNT_SPIKE` | every payment goes to Postgres `transactions`; each micro-batch is joined with `user_profiles` and flags amounts over 10x the user's median (once the user has 5+ payments) |
| `velocity` | `VELOCITY` | 1-minute window sliding every 10 s per user; more than 5 payments raises an alert |
| `travel` | `IMPOSSIBLE_TRAVEL` | each user's last city and time kept in state (`applyInPandasWithState`); faster than 900 km/h raises an alert |

Alerts, each with a `risk_score` (0-1) and `severity`, go to the Postgres
`alerts` table and the `upi.alerts` topic. The rules never read
`is_fraud_injected` or `fraud_type`.

- **Watermark (2 minutes):** events up to 2 minutes late are still counted.
  Older window and user state is freed. Spark drops late rows against the
  previous micro-batch's watermark, so a jump in the watermark takes effect one
  batch later.
- **Checkpoints** (one per query, on the `spark-checkpoints` volume): after a
  crash, Spark re-runs the unfinished micro-batch from the same Kafka offsets.
  Postgres writes are upserts on `txn_id` and `alert_key`, so the replay adds no
  duplicates. The Kafka alert topic is at-least-once: dedupe on `alert_key`.
- **User profiles** are rebuilt from `transactions` every minute, skipping
  payments that already raised an alert. `AMOUNT_SPIKE` starts working once a
  user has 5 payments: after about 25 minutes for most users at the default
  1,000 users, or about 10 minutes with `--users 300`. Fewer users means more
  payments per user, so normal traffic then trips `VELOCITY` about 4 times an
  hour (none at 1,000 users).

**Option A, Spark local mode in a container** (simplest):

```bash
docker compose --profile spark up -d --build detector
docker compose logs -f detector        # "[velocity] batch 12: 1 alerts (VELOCITY=1)"
```

Spark UI with the Structured Streaming tab: http://localhost:4040

**Option B, the compose Spark cluster** (`--profile cluster`):

```bash
docker compose --profile cluster up -d --build
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 /opt/app/streaming/fraud_detector.py
```

The image (`docker/spark.Dockerfile`) has the Kafka connector jars built in, so
no `--packages` is needed.

**Option C, PySpark in WSL2** (needs Java 17):

```bash
pip install pyspark==3.5.3 -r streaming/requirements.txt
PYTHONPATH=. spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
  streaming/fraud_detector.py          # uses localhost:19092 and localhost:5432
```

Settings come from environment variables: `KAFKA_BOOTSTRAP`, `POSTGRES_HOST`,
`CHECKPOINT_DIR`, `STARTING_OFFSETS` (first run only, default `latest`),
`WATERMARK`, `TRIGGER_SECONDS`.

### Dashboard

```bash
docker compose --profile dashboard up -d --build    # http://localhost:8501
```

It refreshes every few seconds and shows transactions per second, alerts by rule
and by city, a feed of the latest alerts, and precision, recall and latency
measured against the planted fraud. A city is where the triggering payment was
made. The quality numbers use the same query as `streaming.score` below: each
rule is scored on the fraud pattern it is meant to catch, and a burst of payments
counts as one case.

### Scoring the detector

```bash
docker compose exec detector python3 -m streaming.score   # or --minutes 30
```

This prints, for each rule, the alert count, precision, recall against its own
fraud pattern, and the average and p95 latency from payment to alert.

### Tests

```bash
docker compose --profile spark run --rm --no-deps detector python3 -m pytest
docker compose exec dashboard python -m pytest tests/test_dashboard.py   # needs Postgres running
```

The rule tests use small hand-made DataFrames. The streaming tests use a file
source instead of Kafka, to check the watermark, state across micro-batches,
and restarting from a checkpoint.

### Resetting

```bash
docker compose down -v   # drops volumes: Kafka data, Postgres tables (init.sql re-runs next start), checkpoints
```
