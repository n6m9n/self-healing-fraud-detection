import uuid
from datetime import UTC, datetime, timedelta

import fakeredis
import pytest

from app.features import FeatureStore
from app.transactions import Transaction


@pytest.fixture
def store():
    return FeatureStore(fakeredis.FakeRedis(decode_responses=True))


def txn(user="u_1", amount=50.0, merchant="m_1", at=None, txn_id=None):
    return Transaction(
        transaction_id=txn_id or str(uuid.uuid4()),
        user_id=user,
        merchant_id=merchant,
        merchant_category="grocery",
        amount=amount,
        currency="USD",
        txn_time=(at or datetime.now(UTC)).isoformat(),
        is_fraud=False,
    )


def test_first_transaction_has_cold_start_features(store):
    feats = store.compute_and_update(txn())
    assert feats["amount_zscore"] == 0.0  # too little history to judge
    assert feats["is_new_merchant"] == 1.0
    assert feats["txn_count_60s"] == 0.0
    assert feats["user_txn_count"] == 0.0


def test_known_merchant_recognized(store):
    store.compute_and_update(txn(merchant="m_9"))
    feats = store.compute_and_update(txn(merchant="m_9"))
    assert feats["is_new_merchant"] == 0.0


def test_zscore_flags_outlier_after_history(store):
    for i in range(20):
        store.compute_and_update(txn(amount=45.0 + (i % 3) * 5))
    feats = store.compute_and_update(txn(amount=5000.0))
    assert feats["amount_zscore"] > 3.0


def test_zscore_zero_when_history_has_no_variance(store):
    for _ in range(20):
        store.compute_and_update(txn(amount=50.0))
    feats = store.compute_and_update(txn(amount=5000.0))
    assert feats["amount_zscore"] == 0.0  # zero std: z-score undefined by design


def test_window_counts_only_include_recent(store):
    now = datetime.now(UTC)
    store.compute_and_update(txn(at=now - timedelta(hours=2)))
    store.compute_and_update(txn(at=now - timedelta(seconds=30)))
    feats = store.compute_and_update(txn(at=now))
    assert feats["txn_count_60s"] == 1.0
    assert feats["txn_count_24h"] == 2.0


def test_redelivery_does_not_double_count(store):
    t = txn(amount=100.0)
    store.compute_and_update(t)
    store.compute_and_update(t)  # redelivered message, same transaction_id
    feats = store.compute_and_update(txn())
    assert feats["user_txn_count"] == 1.0
    assert feats["txn_count_24h"] == 1.0


def test_features_isolated_per_user(store):
    store.compute_and_update(txn(user="u_a", merchant="m_5"))
    feats = store.compute_and_update(txn(user="u_b", merchant="m_5"))
    assert feats["is_new_merchant"] == 1.0
    assert feats["user_txn_count"] == 0.0
