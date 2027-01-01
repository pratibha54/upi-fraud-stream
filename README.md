# upi-fraud-stream

Real-time fraud detection on simulated UPI payments: a generator publishes
transactions to Kafka, Spark Structured Streaming applies fraud rules, and
results land in Postgres for a dashboard.

![Alerts arriving on the live dashboard](docs/demo.gif)

```mermaid
flowchart LR
    G[Generator<br/>1,000 simulated users<br/>1.5% planted fraud] -- "key = user_id" --> K[(Redpanda / Kafka<br/>upi.transactions)]
    subgraph Spark Structured Streaming
        Q1[transactions query<br/>AMOUNT_SPIKE + Isolation Forest]
        Q2[velocity query<br/>1-min sliding window]
        Q3[travel query<br/>last city per user]
    end
    K --> Q1 & Q2 & Q3
    P[(Postgres<br/>user_profiles)] -. "joined into each batch" .-> Q1
    Q1 --> T[(Postgres<br/>transactions)]
    Q1 & Q2 & Q3 --> A[(Postgres<br/>alerts)]
    Q1 & Q2 & Q3 --> KA[(Kafka<br/>upi.alerts)]
    T & A --> D[Streamlit dashboard]
```

## Results

Measured on 31 December 2026 on an 8-thread laptop with 7.7 GB of memory for WSL2 and a
1 GB Spark heap, while a second copy of the stack was also running. All payments are
simulated, and the rules were designed for exactly these fraud patterns, so real fraud
would be harder to catch.

**Throughput: 2,000 payments per second**, with every payment stored and 95% of them
within 6 seconds (30 seconds per rate):

| Payments/s | Delay p95, rules only | Delay p95, with the model | Keeps up? |
|---:|---:|---:|:---:|
| 100 | 2.3 s | 2.4 s | yes |
| 1,000 | 2.7 s | 3.6 s | yes |
| 2,000 | 5.8 s | 8.0 s | yes |
| 5,000 | 67.7 s | 26.4 s | no: Spark ran out of memory |

At 5,000/s the delays cover only the payments stored before the crash. Rates between
2,000 and 5,000 were not tested.

The load test also exposed a flaw, now fixed: the detector used to load every user's
profile into memory each minute. It now loads only the users in the current batch.

**Rules against the Isolation Forest**, on 27,397 payments with 139 planted fraud cases,
from 8 hours of simulated traffic:

| | Rules | Isolation Forest | Either |
|---|---:|---:|---:|
| Precision (flagged payments that were fraud) | 96.5% | 81.6% | 83.3% |
| Caught: all fraud cases | 100% (139 of 139) | 67.6% (94 of 139) | 100% |
| Caught: bursts | 39 of 39 | 39 of 39 | 39 of 39 |
| Caught: amount spikes | 47 of 47 | 2 of 47 | 47 of 47 |
| Caught: impossible travel | 53 of 53 | 53 of 53 | 53 of 53 |

The rules win here. The model found bursts and impossible travel without being told about
either, but it missed most amount spikes: a spike is unusual mainly in its amount, while
the other two are unusual in several ways at once. The model's possible advantage, fraud
that no rule describes, is not something this data can show.

The recording at the top uses about 10 payments per second and extra fraud, so that alerts
arrive quickly.

## Layout

| Folder | Purpose |
|---|---|
| `generator/` | Python producer that simulates UPI transactions (normal and fraudulent) |
| `streaming/` | PySpark Structured Streaming job (`fraud_detector.py`), the rules (`rules.py`), user profiles, scoring |
| `ml/` | Isolation Forest: features, training and comparison with the rules |
| `scripts/` | Load test |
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

To skip the wait for spending history, start a **new, empty** stack with past traffic:
`generator/producer.py --backfill-minutes 480` sends 8 simulated hours at once, then
continues live. Start the detector first. Don't use it on a stack that already has newer
payments: the detector drops events older than its watermark.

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

### The Isolation Forest model

A machine learning model that runs beside the three rules and raises its own
`ML_ANOMALY` alerts. It is trained without labels: it learns what payments usually look
like and flags the ones that are easy to separate from the rest.

```bash
docker compose --profile spark up -d --build detector    # once, to add scikit-learn to the image
docker compose exec detector python3 -m ml.train         # needs 2,000+ payments with history
docker compose restart detector                          # loads ml/models/iforest.joblib
```

`ml.train` trains on the oldest 70% of payments, tests on the newest 30%, and prints
the comparison with the rules shown under [Results](#results). To go back to the rules
alone, delete the model file and restart the detector.

Each payment is described by five numbers, compared with the same user's 50 previous
payments: amount against their median, distance from their usual city, how often they
used this device and this payee, and payments in the last minute. Training and live
scoring run the same SQL (`ml/features.py`), so the model cannot see differently
computed features in production.

### Load test

```bash
docker compose run --rm --no-deps detector python3 -m scripts.load_test    # 100, 1,000 and 5,000 payments/s
```

Stop the generator first. The test uses its own users and deletes their rows
afterwards. A rate "keeps up" if every payment is stored, 95% of them within 10 seconds,
and the backlog clears within 10 seconds of the last one.

### Tests

```bash
docker compose --profile spark run --rm --no-deps detector python3 -m pytest
docker compose exec detector python3 -m pytest tests/test_ml.py           # needs Postgres running
docker compose exec dashboard python -m pytest tests/test_dashboard.py   # needs Postgres running
```

The rule tests use small hand-made DataFrames. The streaming tests use a file
source instead of Kafka, to check the watermark, state across micro-batches,
and restarting from a checkpoint.

### Resetting

```bash
docker compose down -v   # drops volumes: Kafka data, Postgres tables (init.sql re-runs next start), checkpoints
```

## Design decisions

**Why the message key is `user_id`.** Kafka keeps order only within a partition. With the
user as the key, all of a user's payments land in the same partition, in order. The
travel rule depends on that: "the previous city" only means something if payments arrive
in order. Different users still spread over the partitions, so work runs in parallel.

**Why watermarks.** Payments can arrive late, so Spark can't close a time window the
moment it ends. It also can't wait forever, or its memory would grow without limit. The
watermark is the compromise: Spark accepts payments up to 2 minutes late, then drops the
old state. A longer watermark tolerates more delay but uses more memory. Velocity alerts
don't wait for it: they fire as soon as the sixth payment arrives.

**How checkpointing gives fault tolerance.** Before each micro-batch, Spark saves the
Kafka offsets it is about to read, and marks the batch done afterwards. After a crash it
repeats the unfinished batch with the same offsets and restores each user's state. That
can write a row twice, so every Postgres write is an upsert on `txn_id` or `alert_key`.
The result in Postgres: nothing lost, nothing duplicated.

**Why the median, not the average.** One fraud payment of 40x can double a user's average
and hide the next one. It barely moves the median.

**Why scoring never leaks.** The generator labels its fraud, but the rules and the model
never read the labels. Only `streaming/score.py` and the comparison in `ml/train.py` do.
