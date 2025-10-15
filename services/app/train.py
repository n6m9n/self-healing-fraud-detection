"""Train a fraud model from scored transactions and publish it for workers.

Training data = the exact features stored at scoring time (no train/serve
skew). Labels: a human review label when one exists, otherwise the synthetic
ground truth. The trained bundle is written atomically to the shared models
volume; workers hot-reload it within seconds. Every run is recorded in
model_registry with holdout metrics.

Run: docker compose run --rm trainer
"""

import json
import os
import time
from datetime import UTC, datetime

import joblib
import psycopg
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import precision_score, recall_score, roc_auc_score
from sklearn.model_selection import train_test_split

from . import config
from .features import FEATURE_NAMES
from .logging_setup import get_logger
from .scoring import MODEL_PATH, REVIEW_THRESHOLD

log = get_logger("trainer")

MIN_SAMPLES = int(os.getenv("MIN_TRAIN_SAMPLES", "2000"))
# Optional recency window: train only on the last N hours of decisions.
# Fraud patterns drift; a model trained on last quarter's fraud goes blind
# to this week's. 0 = use everything.
TRAIN_WINDOW_HOURS = float(os.getenv("TRAIN_WINDOW_HOURS", "0"))

FETCH_SQL = """
SELECT d.features,
       COALESCE(l.is_fraud, t.is_fraud_truth) AS label,
       (l.transaction_id IS NOT NULL) AS human_labeled
FROM decisions d
JOIN transactions t USING (transaction_id)
LEFT JOIN labels l USING (transaction_id)
WHERE (%(window_h)s = 0 OR d.scored_at > now() - %(window_h)s * interval '1 hour')
"""


def main() -> None:
    cfg = config.load()
    pg = psycopg.connect(cfg.postgres_dsn)
    with pg.cursor() as cur:
        cur.execute(FETCH_SQL, {"window_h": TRAIN_WINDOW_HOURS})
        rows = cur.fetchall()

    if len(rows) < MIN_SAMPLES:
        log.warning(
            "not enough data to train",
            extra={"rows": len(rows), "required": MIN_SAMPLES},
        )
        raise SystemExit(1)

    X = [[row[0][name] for name in FEATURE_NAMES] for row in rows]
    y = [bool(row[1]) for row in rows]
    n_human = sum(1 for row in rows if row[2])
    n_fraud = sum(y)
    if n_fraud < 10 or n_fraud == len(y):
        log.warning("label distribution too skewed to train", extra={"n_fraud": n_fraud})
        raise SystemExit(1)

    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.25, random_state=7, stratify=y
    )

    model = HistGradientBoostingClassifier(
        max_depth=4, max_iter=200, learning_rate=0.1, random_state=7
    )
    t0 = time.perf_counter()
    model.fit(X_train, y_train)
    train_s = time.perf_counter() - t0

    probs = model.predict_proba(X_test)[:, 1]
    flagged = probs >= REVIEW_THRESHOLD
    metrics = {
        "auc": round(float(roc_auc_score(y_test, probs)), 4),
        "precision_at_review": round(float(precision_score(y_test, flagged, zero_division=0)), 4),
        "recall_at_review": round(float(recall_score(y_test, flagged, zero_division=0)), 4),
    }

    version = datetime.now(UTC).strftime("v%Y%m%d-%H%M%S")
    bundle = {"model": model, "feature_names": FEATURE_NAMES, "version": version}
    tmp_path = MODEL_PATH + ".tmp"
    joblib.dump(bundle, tmp_path)
    os.replace(tmp_path, MODEL_PATH)  # atomic publish; workers hot-reload

    with pg.cursor() as cur:
        cur.execute(
            """INSERT INTO model_registry
               (version, n_samples, n_fraud, n_human_labels,
                auc, precision_at_review, recall_at_review)
               VALUES (%s, %s, %s, %s, %s, %s, %s)""",
            (version, len(y), n_fraud, n_human,
             metrics["auc"], metrics["precision_at_review"], metrics["recall_at_review"]),
        )
    pg.commit()

    log.info(
        "model published",
        extra={
            "version": version,
            "n_samples": len(y),
            "n_fraud": n_fraud,
            "n_human_labels": n_human,
            "train_seconds": round(train_s, 2),
            **metrics,
        },
    )
    print(json.dumps({"version": version, **metrics}))


if __name__ == "__main__":
    main()
