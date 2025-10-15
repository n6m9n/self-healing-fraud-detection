-- Runs automatically on first Postgres startup (docker-entrypoint-initdb.d).

CREATE TABLE IF NOT EXISTS transactions (
    transaction_id    UUID PRIMARY KEY,  -- PK doubles as the idempotency key
    user_id           TEXT NOT NULL,
    merchant_id       TEXT NOT NULL,
    merchant_category TEXT NOT NULL,
    amount            NUMERIC(12, 2) NOT NULL,
    currency          TEXT NOT NULL DEFAULT 'USD',
    txn_time          TIMESTAMPTZ NOT NULL,
    -- Synthetic ground-truth label. Exists only because the data is
    -- generated; used for training/evaluation, never on the scoring path.
    is_fraud_truth    BOOLEAN NOT NULL DEFAULT FALSE,
    ingested_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_transactions_user_time
    ON transactions (user_id, txn_time);
