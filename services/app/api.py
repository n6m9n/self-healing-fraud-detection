"""Review API: the human-in-the-loop service, off the hot path.

Serves the reviewer dashboard, the queue of flagged transactions, and
accepts fraud/legit labels that the trainer consumes on the next retrain.
"""

import os
from typing import Literal

import psycopg
import redis
from fastapi import FastAPI, HTTPException
from fastapi.responses import Response
from fastapi.staticfiles import StaticFiles
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from psycopg.rows import dict_row
from pydantic import BaseModel

from . import config
from .logging_setup import get_logger

log = get_logger("api")
cfg = config.load()

app = FastAPI(title="FraudFlow Review API")


def _pg() -> psycopg.Connection:
    return psycopg.connect(cfg.postgres_dsn, row_factory=dict_row)


class Label(BaseModel):
    is_fraud: bool
    labeled_by: str = "reviewer"


@app.get("/healthz")
def healthz() -> dict:
    return {"status": "ok"}


@app.get("/api/review/queue")
def review_queue(
    limit: int = 50, decision: Literal["review", "block", "all"] = "all"
) -> list[dict]:
    """Flagged transactions that no human has labeled yet, oldest first."""
    where = "d.decision <> 'allow'" if decision == "all" else "d.decision = %(decision)s"
    with _pg() as pg, pg.cursor() as cur:
        cur.execute(
            f"""
            SELECT t.transaction_id, t.user_id, t.merchant_id, t.merchant_category,
                   t.amount, t.currency, t.txn_time,
                   d.score, d.decision, d.model_version, d.features, d.scored_at
            FROM decisions d
            JOIN transactions t USING (transaction_id)
            LEFT JOIN labels l USING (transaction_id)
            WHERE {where} AND l.transaction_id IS NULL
            ORDER BY d.scored_at ASC
            LIMIT %(limit)s
            """,
            {"limit": min(limit, 200), "decision": decision},
        )
        return cur.fetchall()


@app.post("/api/review/{transaction_id}")
def submit_label(transaction_id: str, label: Label) -> dict:
    with _pg() as pg, pg.cursor() as cur:
        cur.execute(
            """
            INSERT INTO labels (transaction_id, is_fraud, labeled_by)
            SELECT transaction_id, %s, %s FROM transactions
            WHERE transaction_id = %s
            ON CONFLICT (transaction_id)
            DO UPDATE SET is_fraud = EXCLUDED.is_fraud,
                          labeled_by = EXCLUDED.labeled_by,
                          labeled_at = now()
            RETURNING transaction_id
            """,
            (label.is_fraud, label.labeled_by, transaction_id),
        )
        row = cur.fetchone()
        pg.commit()
    if row is None:
        raise HTTPException(status_code=404, detail="unknown transaction")
    log.info(
        "label recorded",
        extra={"txn_id": transaction_id, "is_fraud": label.is_fraud, "by": label.labeled_by},
    )
    return {"transaction_id": transaction_id, "is_fraud": label.is_fraud}


@app.get("/api/stats")
def stats() -> dict:
    r = redis.Redis.from_url(cfg.redis_url, decode_responses=True)
    with _pg() as pg, pg.cursor() as cur:
        cur.execute(
            """
            SELECT count(*) AS total,
                   count(*) FILTER (WHERE decision = 'review') AS review,
                   count(*) FILTER (WHERE decision = 'block') AS block,
                   avg(latency_ms)::real AS avg_latency_ms,
                   percentile_cont(0.99) WITHIN GROUP (ORDER BY latency_ms)::real
                       AS p99_latency_ms
            FROM decisions
            """
        )
        decisions = cur.fetchone()
        cur.execute(
            """
            SELECT count(*) AS labeled,
                   count(*) FILTER (WHERE l.is_fraud) AS confirmed_fraud
            FROM labels l
            """
        )
        labels = cur.fetchone()
        cur.execute("SELECT * FROM model_registry ORDER BY trained_at DESC LIMIT 1")
        model = cur.fetchone()
        cur.execute(
            """
            SELECT count(*) AS pending
            FROM decisions d
            LEFT JOIN labels l USING (transaction_id)
            WHERE d.decision <> 'allow' AND l.transaction_id IS NULL
            """
        )
        pending = cur.fetchone()

    total = decisions["total"] or 0
    flagged = (decisions["review"] or 0) + (decisions["block"] or 0)
    labeled = labels["labeled"] or 0
    return {
        "decisions": decisions,
        "flag_rate": round(flagged / total, 4) if total else 0.0,
        "review_pending": pending["pending"],
        "labels": labels,
        "reviewer_precision": (
            round(labels["confirmed_fraud"] / labeled, 4) if labeled else None
        ),
        "model": model,
        "stream_depth": r.xlen(cfg.stream_key),
    }


@app.get("/metrics")
def metrics_endpoint() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

# Static dashboard build (present in the container image; absent in dev)
if os.path.isdir("/srv/static"):
    app.mount("/", StaticFiles(directory="/srv/static", html=True), name="dashboard")
