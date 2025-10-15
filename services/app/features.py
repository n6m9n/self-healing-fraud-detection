"""Redis-backed online feature store.

Per-user state, all with a 30-day TTL refreshed on activity:
- ``fs:{user}:recent``  sorted set of recent txns (score = epoch ms) for
  rolling window counts; trimmed to the largest window as we go
- ``fs:{user}:stats``   hash of running aggregates (n, sum, sumsq) for the
  amount z-score
- ``fs:{user}:merchants`` set of merchants this user has paid before

Features for a transaction are computed from history *before* the
transaction itself is added — the same view the model sees in training,
and no leakage of the current event into its own features.
"""

import json
import math
from datetime import datetime

import redis

from .transactions import Transaction

FEATURE_NAMES = [
    "amount",
    "log_amount",
    "amount_zscore",
    "txn_count_60s",
    "txn_count_24h",
    "is_new_merchant",
    "seconds_since_last_txn",
    "user_txn_count",
]

_TTL_S = 30 * 24 * 3600
_WINDOW_24H_MS = 24 * 3600 * 1000
_MAX_GAP_S = 7 * 24 * 3600.0  # cap for "seconds since last txn"


def _epoch_ms(iso_ts: str) -> int:
    return int(datetime.fromisoformat(iso_ts).timestamp() * 1000)


class FeatureStore:
    def __init__(self, r: redis.Redis):
        self._r = r

    def compute_and_update(self, txn: Transaction) -> dict[str, float]:
        """Compute features from history, then fold the txn into history."""
        now_ms = _epoch_ms(txn.txn_time)
        k_recent = f"fs:{txn.user_id}:recent"
        k_stats = f"fs:{txn.user_id}:stats"
        k_merchants = f"fs:{txn.user_id}:merchants"

        pipe = self._r.pipeline(transaction=False)
        pipe.zcount(k_recent, now_ms - 60_000, "+inf")
        pipe.zcount(k_recent, now_ms - _WINDOW_24H_MS, "+inf")
        pipe.zrange(k_recent, -1, -1, withscores=True)
        pipe.hmget(k_stats, "n", "sum", "sumsq")
        pipe.sismember(k_merchants, txn.merchant_id)
        pipe.zscore(k_recent, txn.transaction_id)
        count_60s, count_24h, last, stats, known_merchant, already_seen = pipe.execute()

        n, s, ss = (float(x) if x is not None else 0.0 for x in stats)
        if n >= 5:
            mean = s / n
            var = max(ss / n - mean * mean, 0.0)
            std = math.sqrt(var)
            zscore = (txn.amount - mean) / std if std > 1e-9 else 0.0
        else:
            zscore = 0.0  # not enough history to judge

        gap_s = (now_ms - last[0][1]) / 1000.0 if last else _MAX_GAP_S

        features = {
            "amount": txn.amount,
            "log_amount": math.log1p(txn.amount),
            "amount_zscore": round(zscore, 4),
            "txn_count_60s": float(count_60s),
            "txn_count_24h": float(count_24h),
            "is_new_merchant": 0.0 if known_merchant else 1.0,
            "seconds_since_last_txn": round(min(gap_s, _MAX_GAP_S), 3),
            "user_txn_count": n,
        }

        # At-least-once redelivery: this txn is already folded into history,
        # so folding it again would double-count the running aggregates.
        if already_seen is not None:
            return features

        pipe = self._r.pipeline(transaction=False)
        pipe.zadd(k_recent, {txn.transaction_id: now_ms})
        pipe.zremrangebyscore(k_recent, "-inf", now_ms - _WINDOW_24H_MS)
        pipe.hincrbyfloat(k_stats, "n", 1)
        pipe.hincrbyfloat(k_stats, "sum", txn.amount)
        pipe.hincrbyfloat(k_stats, "sumsq", txn.amount * txn.amount)
        pipe.sadd(k_merchants, txn.merchant_id)
        for key in (k_recent, k_stats, k_merchants):
            pipe.expire(key, _TTL_S)
        pipe.execute()

        return features


def features_to_json(features: dict[str, float]) -> str:
    return json.dumps(features)
