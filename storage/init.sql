-- Runs once, on the first start of the postgres container (empty volume).
-- To re-run after changing it: docker compose down -v && docker compose up -d

-- One row per message from the upi.transactions topic (generator/producer.py).
-- Columns use the message's field names, except the message's "timestamp",
-- which is stored as event_time. txn_id is the primary key, so when Spark
-- replays a micro-batch after a crash, ON CONFLICT DO NOTHING skips the rows
-- it already wrote.
CREATE TABLE IF NOT EXISTS transactions (
    txn_id             TEXT PRIMARY KEY,
    user_id            TEXT           NOT NULL,      -- e.g. U00042
    amount             NUMERIC(12, 2) NOT NULL CHECK (amount > 0),  -- INR
    payee_id           TEXT           NOT NULL,      -- e.g. P01234
    city               TEXT           NOT NULL,
    event_time         TIMESTAMPTZ    NOT NULL,      -- the message's "timestamp"
    device_id          TEXT           NOT NULL,
    channel            TEXT           NOT NULL CHECK (channel IN ('UPI', 'card')),
    -- Answer key planted by the generator. Used only to score the detector,
    -- which must never read these two columns.
    is_fraud_injected  BOOLEAN        NOT NULL DEFAULT false,
    fraud_type         TEXT CHECK (fraud_type IN ('burst', 'spike', 'impossible_travel')),
    ingested_at        TIMESTAMPTZ    NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_transactions_user_time
    ON transactions (user_id, event_time);

-- Each user's usual spending, for the AMOUNT_SPIKE rule. streaming/profiles.py
-- rebuilds it from `transactions` every minute (skipping transactions that
-- already raised an alert), and the detector joins it into every micro-batch.
CREATE TABLE IF NOT EXISTS user_profiles (
    user_id        TEXT PRIMARY KEY,
    txn_count      INTEGER        NOT NULL,
    avg_amount     NUMERIC(12, 2) NOT NULL,
    median_amount  NUMERIC(12, 2) NOT NULL,
    max_amount     NUMERIC(12, 2) NOT NULL,
    updated_at     TIMESTAMPTZ    NOT NULL DEFAULT now()
);

-- One row per alert. alert_key makes every write idempotent, so a replayed
-- micro-batch updates its own rows instead of adding new ones:
--   AMOUNT_SPIKE, IMPOSSIBLE_TRAVEL, ML_ANOMALY  '<rule>:<txn_id>'
--   VELOCITY                                     'VELOCITY:<user_id>:<window_start>'
-- txn_id has no foreign key: the velocity and travel queries run separately
-- from the query that writes `transactions`, so an alert can arrive first.
CREATE TABLE IF NOT EXISTS alerts (
    alert_id      BIGSERIAL PRIMARY KEY,
    alert_key     TEXT        NOT NULL UNIQUE,
    txn_id        TEXT,                          -- the transaction that triggered it
    user_id       TEXT        NOT NULL,
    rule          TEXT        NOT NULL CHECK (rule IN ('VELOCITY', 'AMOUNT_SPIKE', 'IMPOSSIBLE_TRAVEL', 'ML_ANOMALY')),
    severity      TEXT        NOT NULL CHECK (severity IN ('LOW', 'MEDIUM', 'HIGH')),
    risk_score    NUMERIC(4, 3) NOT NULL CHECK (risk_score BETWEEN 0 AND 1),
    details       JSONB,
    event_time    TIMESTAMPTZ NOT NULL,          -- event time of the triggering transaction
    window_start  TIMESTAMPTZ,                   -- VELOCITY only
    window_end    TIMESTAMPTZ,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()  -- when the alert was first raised
);

CREATE INDEX IF NOT EXISTS idx_alerts_created ON alerts (created_at DESC);
CREATE INDEX IF NOT EXISTS idx_alerts_user    ON alerts (user_id, rule, window_start);
CREATE INDEX IF NOT EXISTS idx_alerts_txn     ON alerts (txn_id);
