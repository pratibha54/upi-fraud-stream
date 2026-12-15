-- Runs once, on the first start of the postgres container (empty volume).
-- To re-run after changing it: docker compose down -v && docker compose up -d

-- One row per message from the upi.transactions topic (generator/producer.py).
-- Columns use the message's field names, except the message's "timestamp",
-- which is stored as event_time.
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

CREATE TABLE IF NOT EXISTS alerts (
    alert_id      BIGSERIAL PRIMARY KEY,
    txn_id        TEXT        REFERENCES transactions (txn_id),
    user_id       TEXT        NOT NULL,
    rule          TEXT        NOT NULL,          -- e.g. BURST, SPIKE, IMPOSSIBLE_TRAVEL
    severity      TEXT        NOT NULL CHECK (severity IN ('LOW', 'MEDIUM', 'HIGH')),
    details       JSONB,
    window_start  TIMESTAMPTZ,
    window_end    TIMESTAMPTZ,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_alerts_created ON alerts (created_at DESC);
CREATE INDEX IF NOT EXISTS idx_alerts_user    ON alerts (user_id);
