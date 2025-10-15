-- Scoring output. One decision per transaction; features are stored as they
-- were at scoring time so training reads exactly what the model would have
-- seen (no train/serve skew).
CREATE TABLE IF NOT EXISTS decisions (
    transaction_id UUID PRIMARY KEY REFERENCES transactions (transaction_id),
    score          REAL,               -- NULL until a model is deployed
    decision       TEXT NOT NULL CHECK (decision IN ('allow', 'review', 'block')),
    model_version  TEXT,
    features       JSONB NOT NULL,
    latency_ms     REAL,               -- feature computation + model inference
    scored_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_decisions_flagged
    ON decisions (scored_at) WHERE decision <> 'allow';

-- Human review labels (Week 3). Kept separate from synthetic ground truth;
-- training prefers a human label when both exist.
CREATE TABLE IF NOT EXISTS labels (
    transaction_id UUID PRIMARY KEY REFERENCES transactions (transaction_id),
    is_fraud       BOOLEAN NOT NULL,
    labeled_by     TEXT NOT NULL DEFAULT 'reviewer',
    labeled_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Every trained model, with its holdout metrics.
CREATE TABLE IF NOT EXISTS model_registry (
    version      TEXT PRIMARY KEY,
    trained_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    n_samples    INTEGER NOT NULL,
    n_fraud      INTEGER NOT NULL,
    n_human_labels INTEGER NOT NULL DEFAULT 0,
    auc          REAL,
    precision_at_review REAL,
    recall_at_review    REAL
);
