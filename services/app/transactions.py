"""Synthetic transaction generation.

Each user gets a stable spending profile (log-normal amount distribution and
a small set of habitual merchants), so per-user features like "is this
amount unusual?" are learnable.

Fraud is injected as *campaigns*, the way it actually arrives, rather than
as independent one-off transactions:

- **blowout** — a stolen card maxed out in one blatant purchase (6–10σ)
- **card testing** — a run of tiny probe charges at an unfamiliar online
  merchant to check the card works, then escalating real charges
- **account takeover** — a spree of individually plausible purchases (2–4σ)
  at several merchants the victim never uses, in quick succession

The burst patterns exist to exercise the velocity features
(txn_count_60s / seconds_since_last_txn): a card-testing probe is invisible
by amount alone. Campaign steps are spaced a deterministic number of normal
transactions apart (not wall-clock), so generation is reproducible per seed.

`is_fraud` is the synthetic ground-truth label — it is stored for
training/evaluation but must never be read on the scoring path.
"""

import random
import uuid
from collections import deque
from dataclasses import asdict, dataclass
from datetime import UTC, datetime

MERCHANT_CATEGORIES = [
    "grocery", "restaurant", "fuel", "online_retail", "travel",
    "entertainment", "utilities", "healthcare", "electronics", "jewelry",
]

# Ordinary spending skews toward everyday categories; injected fraud favors
# resale-friendly ones (electronics, jewelry, travel).
_NORMAL_CATEGORY_WEIGHTS = [8, 7, 6, 6, 2, 3, 3, 2, 1, 1]
_FRAUD_CATEGORIES = ["electronics", "jewelry", "travel", "online_retail"]

# (campaign builder name, weight, expected steps) — expected steps keep the
# overall fraud fraction at fraud_rate even though campaigns are multi-txn
_CAMPAIGN_MIX = [("blowout", 0.25, 1.0), ("card_testing", 0.40, 5.5), ("takeover", 0.35, 6.0)]
_EXPECTED_STEPS = sum(w * s for _, w, s in _CAMPAIGN_MIX)


@dataclass(frozen=True)
class Transaction:
    transaction_id: str
    user_id: str
    merchant_id: str
    merchant_category: str
    amount: float
    currency: str
    txn_time: str  # ISO 8601 UTC
    is_fraud: bool  # synthetic ground truth, never used for scoring

    def to_stream_fields(self) -> dict[str, str]:
        d = asdict(self)
        d["amount"] = f"{self.amount:.2f}"
        d["is_fraud"] = "1" if self.is_fraud else "0"
        return d

    @classmethod
    def from_stream_fields(cls, fields: dict[str, str]) -> "Transaction":
        return cls(
            transaction_id=fields["transaction_id"],
            user_id=fields["user_id"],
            merchant_id=fields["merchant_id"],
            merchant_category=fields["merchant_category"],
            amount=float(fields["amount"]),
            currency=fields["currency"],
            txn_time=fields["txn_time"],
            is_fraud=fields["is_fraud"] == "1",
        )


@dataclass(frozen=True)
class _UserProfile:
    user_id: str
    amount_mu: float  # log-space mean of typical spend
    amount_sigma: float
    habitual_merchants: tuple[str, ...]


@dataclass(frozen=True)
class _Step:
    user: _UserProfile
    merchant_id: str
    amount: float


class TransactionGenerator:
    def __init__(self, n_users: int, n_merchants: int, fraud_rate: float, seed: int):
        self._rng = random.Random(seed)
        self._campaign_start_prob = fraud_rate / _EXPECTED_STEPS
        self._merchants = {
            f"m_{i:04d}": self._rng.choices(MERCHANT_CATEGORIES, _NORMAL_CATEGORY_WEIGHTS)[0]
            for i in range(n_merchants)
        }
        merchant_ids = list(self._merchants)
        self._fraud_merchants = [
            m for m, cat in self._merchants.items() if cat in _FRAUD_CATEGORIES
        ] or merchant_ids
        self._users = [
            _UserProfile(
                user_id=f"u_{i:05d}",
                # typical spend centred anywhere from ~$12 to ~$150
                amount_mu=self._rng.uniform(2.5, 5.0),
                amount_sigma=self._rng.uniform(0.4, 0.8),
                habitual_merchants=tuple(self._rng.sample(merchant_ids, k=self._rng.randint(3, 8))),
            )
            for i in range(n_users)
        ]
        self._campaign: deque[_Step] = deque()
        self._normal_until_step = 0

    # -- campaign builders ---------------------------------------------------

    def _unfamiliar_merchants(self, user: _UserProfile, k: int) -> list[str]:
        pool = [m for m in self._fraud_merchants if m not in user.habitual_merchants]
        chosen = self._rng.sample(pool, k=min(k, len(pool)))
        return chosen or [self._rng.choice(self._fraud_merchants)]

    def _build_blowout(self, user: _UserProfile) -> list[_Step]:
        sigmas = self._rng.uniform(6, 10)
        amount = self._rng.lognormvariate(user.amount_mu + sigmas * user.amount_sigma, 0.3)
        return [_Step(user, self._unfamiliar_merchants(user, 1)[0], amount)]

    def _build_card_testing(self, user: _UserProfile) -> list[_Step]:
        merchants = self._unfamiliar_merchants(user, 2)
        probes = [
            _Step(user, self._rng.choice(merchants), self._rng.uniform(0.9, 8.0))
            for _ in range(self._rng.randint(3, 5))
        ]
        # probes passed — escalate with real charges
        cashouts = [
            _Step(
                user,
                self._rng.choice(merchants),
                self._rng.lognormvariate(
                    user.amount_mu + self._rng.uniform(2 + i, 4 + i) * user.amount_sigma, 0.3
                ),
            )
            for i in range(self._rng.randint(1, 3))
        ]
        return probes + cashouts

    def _build_takeover(self, user: _UserProfile) -> list[_Step]:
        merchants = self._unfamiliar_merchants(user, self._rng.randint(3, 6))
        return [
            _Step(
                user,
                m,
                self._rng.lognormvariate(
                    user.amount_mu + self._rng.uniform(2.0, 4.0) * user.amount_sigma, 0.3
                ),
            )
            for m in merchants
            for _ in range(self._rng.randint(1, 2))
        ]

    def _start_campaign(self) -> None:
        user = self._rng.choice(self._users)
        kind = self._rng.choices(
            [name for name, _, _ in _CAMPAIGN_MIX],
            [w for _, w, _ in _CAMPAIGN_MIX],
        )[0]
        builder = {
            "blowout": self._build_blowout,
            "card_testing": self._build_card_testing,
            "takeover": self._build_takeover,
        }[kind]
        self._campaign.extend(builder(user))
        self._normal_until_step = 0  # first step fires on the next call

    # -- emission -------------------------------------------------------------

    def next(self) -> Transaction:
        rng = self._rng

        if self._campaign and self._normal_until_step <= 0:
            step = self._campaign.popleft()
            # a handful of normal transactions between steps keeps the burst
            # spread over seconds-to-minutes at realistic stream rates
            self._normal_until_step = rng.randint(2, 25)
            return self._emit(step.user, step.merchant_id, step.amount, is_fraud=True)
        self._normal_until_step -= 1

        if not self._campaign and rng.random() < self._campaign_start_prob:
            self._start_campaign()

        user = rng.choice(self._users)
        amount = rng.lognormvariate(user.amount_mu, user.amount_sigma)
        # Mostly habitual merchants, occasionally somewhere new.
        if rng.random() < 0.85:
            merchant_id = rng.choice(user.habitual_merchants)
        else:
            merchant_id = rng.choice(list(self._merchants))
        return self._emit(user, merchant_id, amount, is_fraud=False)

    def _emit(
        self, user: _UserProfile, merchant_id: str, amount: float, is_fraud: bool
    ) -> Transaction:
        return Transaction(
            transaction_id=str(uuid.uuid4()),
            user_id=user.user_id,
            merchant_id=merchant_id,
            merchant_category=self._merchants[merchant_id],
            amount=round(min(max(amount, 0.5), 50_000.0), 2),
            currency="USD",
            txn_time=datetime.now(UTC).isoformat(),
            is_fraud=is_fraud,
        )
