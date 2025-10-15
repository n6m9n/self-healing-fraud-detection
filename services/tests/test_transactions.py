from app.transactions import Transaction, TransactionGenerator


def make_gen(fraud_rate=0.01, seed=42):
    return TransactionGenerator(n_users=100, n_merchants=50, fraud_rate=fraud_rate, seed=seed)


def test_stream_roundtrip_preserves_everything():
    txn = make_gen().next()
    assert Transaction.from_stream_fields(txn.to_stream_fields()) == txn


def test_generation_is_deterministic_per_seed():
    a = [make_gen(seed=7).next() for _ in range(5)]
    b = [make_gen(seed=7).next() for _ in range(5)]
    assert [t.amount for t in a] == [t.amount for t in b]
    assert [t.user_id for t in a] == [t.user_id for t in b]


def test_fraud_rate_is_approximately_configured():
    # Fraud arrives in multi-txn campaigns, so the realized rate is noisier
    # than i.i.d. injection — bounds are correspondingly wider.
    gen = make_gen(fraud_rate=0.05)
    txns = [gen.next() for _ in range(10000)]
    rate = sum(t.is_fraud for t in txns) / len(txns)
    assert 0.025 < rate < 0.075


def _fraud_by_user(fraud_rate=0.2, n=20000):
    gen = make_gen(fraud_rate=fraud_rate)
    by_user = {}
    for t in (gen.next() for _ in range(n)):
        if t.is_fraud:
            by_user.setdefault(t.user_id, []).append(t)
    return by_user


def test_fraud_clusters_into_campaigns():
    by_user = _fraud_by_user()
    assert any(len(txns) >= 3 for txns in by_user.values())


def test_card_testing_probes_then_escalates():
    # Some victim must show the card-testing signature: tiny probe charges
    # (invisible by amount alone) followed by a much larger cash-out.
    by_user = _fraud_by_user()
    assert any(
        min(t.amount for t in txns) < 10 and max(t.amount for t in txns) > 100
        for txns in by_user.values()
        if len(txns) >= 4
    )


def test_campaigns_interleave_with_normal_traffic():
    gen = make_gen(fraud_rate=0.2)
    txns = [gen.next() for _ in range(2000)]
    fraud_positions = [i for i, t in enumerate(txns) if t.is_fraud]
    assert fraud_positions, "no fraud generated"
    gaps = [b - a for a, b in zip(fraud_positions, fraud_positions[1:], strict=False)]
    assert all(g >= 2 for g in gaps)  # never back-to-back stream entries
