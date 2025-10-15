"""Scoring worker: the hot path of the pipeline.

stream → features (Redis) → model → decision → Postgres, per batch.

Delivery semantics:
- At-least-once: a message is XACKed only after its batch has been committed
  to Postgres. If a worker dies mid-batch, the messages stay pending and are
  reclaimed by another worker via XAUTOCLAIM after CLAIM_IDLE_MS.
- Idempotent: redelivered messages dedupe on the transaction_id primary key
  (INSERT ... ON CONFLICT DO NOTHING), and the feature store skips history
  updates for transactions it has already folded in.

Latency accounting per transaction: feature computation is timed
individually; model inference is vectorized per batch and attributed evenly.
"""

import os
import signal
import socket
import time

import psycopg
import redis

from . import config, metrics
from .features import FeatureStore, features_to_json
from .logging_setup import get_logger
from .scoring import Scorer, decide
from .transactions import Transaction

log = get_logger("worker")


def _stream_entry_ms(msg_id: str) -> int:
    return int(msg_id.split("-", 1)[0])

INSERT_TXN_SQL = """
INSERT INTO transactions
  (transaction_id, user_id, merchant_id, merchant_category,
   amount, currency, txn_time, is_fraud_truth)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (transaction_id) DO NOTHING
"""

INSERT_DECISION_SQL = """
INSERT INTO decisions
  (transaction_id, score, decision, model_version, features, latency_ms)
VALUES (%s, %s, %s, %s, %s, %s)
ON CONFLICT (transaction_id) DO NOTHING
"""


def _ensure_group(r: redis.Redis, cfg: config.Config) -> None:
    try:
        r.xgroup_create(cfg.stream_key, cfg.consumer_group, id="0", mkstream=True)
        log.info("created consumer group", extra={"group": cfg.consumer_group})
    except redis.exceptions.ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise


def _process_batch(
    pg: psycopg.Connection,
    store: FeatureStore,
    scorer: Scorer,
    entries: list[tuple[str, dict]],
) -> dict[str, int]:
    txns: list[Transaction] = []
    feature_dicts: list[dict[str, float]] = []
    feature_ms: list[float] = []

    for _msg_id, fields in entries:
        txn = Transaction.from_stream_fields(fields)
        t0 = time.perf_counter()
        feats = store.compute_and_update(txn)
        feature_ms.append((time.perf_counter() - t0) * 1000)
        txns.append(txn)
        feature_dicts.append(feats)

    t0 = time.perf_counter()
    scores = scorer.score_batch(feature_dicts)
    infer_ms_each = (time.perf_counter() - t0) * 1000 / len(entries)

    txn_rows, decision_rows = [], []
    outcome_counts = {"allow": 0, "review": 0, "block": 0}
    for txn, feats, score, f_ms in zip(txns, feature_dicts, scores, feature_ms, strict=True):
        decision = decide(score)
        outcome_counts[decision] += 1
        metrics.SCORING_LATENCY.observe((f_ms + infer_ms_each) / 1000)
        txn_rows.append((
            txn.transaction_id, txn.user_id, txn.merchant_id, txn.merchant_category,
            txn.amount, txn.currency, txn.txn_time, txn.is_fraud,
        ))
        decision_rows.append((
            txn.transaction_id, score, decision, scorer.version,
            features_to_json(feats), round(f_ms + infer_ms_each, 3),
        ))
        if decision != "allow":
            log.info(
                "flagged",
                extra={
                    "txn_id": txn.transaction_id,
                    "user_id": txn.user_id,
                    "amount": txn.amount,
                    "score": round(score, 4),
                    "decision": decision,
                },
            )

    with pg.cursor() as cur:
        cur.executemany(INSERT_TXN_SQL, txn_rows)
        cur.executemany(INSERT_DECISION_SQL, decision_rows)
    pg.commit()
    return outcome_counts


def run(cfg: config.Config, consumer_name: str) -> None:
    r = redis.Redis.from_url(cfg.redis_url, decode_responses=True)
    pg = psycopg.connect(cfg.postgres_dsn)
    store = FeatureStore(r)
    scorer = Scorer()
    _ensure_group(r, cfg)
    log.info("worker starting", extra={"consumer": consumer_name, "model": scorer.version})

    running = True

    def stop(signum, frame):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    processed = 0
    autoclaim_cursor = "0-0"
    last_autoclaim = 0.0

    while running:
        entries: list[tuple[str, dict]] = []

        # Periodically adopt messages a dead consumer never acked.
        now = time.monotonic()
        if now - last_autoclaim >= cfg.claim_idle_ms / 1000:
            autoclaim_cursor, claimed, _deleted = r.xautoclaim(
                cfg.stream_key, cfg.consumer_group, consumer_name,
                min_idle_time=cfg.claim_idle_ms, start_id=autoclaim_cursor,
                count=cfg.batch_size,
            )
            if claimed:
                log.info("reclaimed pending messages", extra={"count": len(claimed)})
                entries.extend(claimed)
            if autoclaim_cursor == "0-0":
                last_autoclaim = now  # full pass done; wait before next sweep

        if not entries:
            resp = r.xreadgroup(
                cfg.consumer_group, consumer_name,
                {cfg.stream_key: ">"}, count=cfg.batch_size, block=cfg.block_ms,
            )
            if resp:
                entries = resp[0][1]

        if not entries:
            continue

        outcomes = _process_batch(pg, store, scorer, entries)
        # Ack only after commit — crash before this line means redelivery,
        # and dedupe makes redelivery harmless.
        r.xack(cfg.stream_key, cfg.consumer_group, *[msg_id for msg_id, _ in entries])

        commit_ms = time.time() * 1000
        for msg_id, _ in entries:
            metrics.E2E_LATENCY.observe(max(commit_ms - _stream_entry_ms(msg_id), 0) / 1000)
        metrics.PROCESSED.inc(len(entries))
        for outcome, count in outcomes.items():
            metrics.DECISIONS.labels(decision=outcome).inc(count)
        metrics.STREAM_DEPTH.set(r.xlen(cfg.stream_key))
        pending = r.xpending(cfg.stream_key, cfg.consumer_group)
        metrics.STREAM_PENDING.set(pending["pending"])

        processed += len(entries)
        if processed % 1000 < len(entries):
            log.info(
                "processed",
                extra={"count": processed, "model": scorer.version, **outcomes},
            )

    log.info("worker stopped", extra={"total_processed": processed})


def main() -> None:
    cfg = config.load()
    metrics.serve()
    consumer_name = os.getenv("CONSUMER_NAME") or f"{socket.gethostname()}-{os.getpid()}"
    backoff = 1.0
    while True:
        try:
            run(cfg, consumer_name)
            return
        except (redis.exceptions.ConnectionError, psycopg.OperationalError) as e:
            log.warning("connection lost, retrying", extra={"error": str(e), "backoff_s": backoff})
            time.sleep(backoff)
            backoff = min(backoff * 2, 30.0)


if __name__ == "__main__":
    main()
