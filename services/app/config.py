"""Configuration for all services, sourced from environment variables.

Every service in the pipeline reads the same config object so that
connection settings live in exactly one place (docker-compose.yml / .env).
"""

import os
from dataclasses import dataclass, field


def _int(name: str, default: int) -> int:
    return int(os.getenv(name, str(default)))


def _float(name: str, default: float) -> float:
    return float(os.getenv(name, str(default)))


@dataclass(frozen=True)
class Config:
    # Redis (stream + feature store)
    redis_url: str = field(default_factory=lambda: os.getenv("REDIS_URL", "redis://localhost:6379/0"))
    stream_key: str = field(default_factory=lambda: os.getenv("STREAM_KEY", "transactions"))
    consumer_group: str = field(default_factory=lambda: os.getenv("CONSUMER_GROUP", "scorers"))
    # Bound stream memory; consumers that fall this far behind lose data,
    # which is the explicit backpressure limit we load-test against.
    stream_maxlen: int = field(default_factory=lambda: _int("STREAM_MAXLEN", 100_000))

    # Postgres (durable store)
    postgres_dsn: str = field(default_factory=lambda: os.getenv(
        "POSTGRES_DSN", "postgresql://fraud:fraud@localhost:5432/fraud"
    ))

    # Producer
    target_tps: float = field(default_factory=lambda: _float("TARGET_TPS", 20.0))
    n_users: int = field(default_factory=lambda: _int("N_USERS", 500))
    n_merchants: int = field(default_factory=lambda: _int("N_MERCHANTS", 200))
    fraud_rate: float = field(default_factory=lambda: _float("FRAUD_RATE", 0.01))
    rng_seed: int = field(default_factory=lambda: _int("RNG_SEED", 7))

    # Worker
    batch_size: int = field(default_factory=lambda: _int("BATCH_SIZE", 100))
    block_ms: int = field(default_factory=lambda: _int("BLOCK_MS", 5000))
    # Pending messages older than this are reclaimed from dead consumers.
    claim_idle_ms: int = field(default_factory=lambda: _int("CLAIM_IDLE_MS", 30_000))


def load() -> Config:
    return Config()
