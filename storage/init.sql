-- Runs once, on the first start of the postgres container (empty volume).
-- To re-run after changing it: docker compose down -v && docker compose up -d

CREATE TABLE IF NOT EXISTS transactions (
    txn_id        TEXT PRIMARY KEY,
    payer_vpa     TEXT        NOT NULL,          -- e.g. ravi@okbank
    payee_vpa     TEXT        NOT NULL,
    amount        NUMERIC(12, 2) NOT NULL CHECK (amount > 0),
    currency      CHAR(3)     NOT NULL DEFAULT 'INR',
    device_id     TEXT,
    location      TEXT,
    status        TEXT        NOT NULL DEFAULT 'SUCCESS',
    event_time    TIMESTAMPTZ NOT NULL,          -- when the payment happened
    ingested_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_transactions_payer_time
    ON transactions (payer_vpa, event_time);

CREATE TABLE IF NOT EXISTS alerts (
    alert_id      BIGSERIAL PRIMARY KEY,
    txn_id        TEXT        REFERENCES transactions (txn_id),
    payer_vpa     TEXT        NOT NULL,
    rule          TEXT        NOT NULL,          -- e.g. HIGH_VELOCITY, LARGE_AMOUNT
    severity      TEXT        NOT NULL CHECK (severity IN ('LOW', 'MEDIUM', 'HIGH')),
    details       JSONB,
    window_start  TIMESTAMPTZ,
    window_end    TIMESTAMPTZ,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_alerts_created ON alerts (created_at DESC);
CREATE INDEX IF NOT EXISTS idx_alerts_payer   ON alerts (payer_vpa);
