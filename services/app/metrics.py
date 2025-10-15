"""Prometheus metrics, shared across services.

Producer and worker are not HTTP services, so each starts a tiny metrics
HTTP server on METRICS_PORT; the API mounts /metrics on its own app.
Prometheus discovers worker replicas via compose DNS (dns_sd_configs).
"""

import os

from prometheus_client import Counter, Gauge, Histogram, start_http_server

METRICS_PORT = int(os.getenv("METRICS_PORT", "9100"))

# Latency buckets tuned around the 100ms budget for the hot path
_LATENCY_BUCKETS = (
    0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 1.0, 2.5,
)
_E2E_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 15.0, 60.0)

PRODUCED = Counter("fraudflow_produced_total", "Transactions emitted to the stream")

PROCESSED = Counter("fraudflow_processed_total", "Transactions scored and persisted")
DECISIONS = Counter("fraudflow_decisions_total", "Decisions by outcome", ["decision"])
SCORING_LATENCY = Histogram(
    "fraudflow_scoring_latency_seconds",
    "Per-transaction feature computation + model inference",
    buckets=_LATENCY_BUCKETS,
)
E2E_LATENCY = Histogram(
    "fraudflow_e2e_latency_seconds",
    "Stream entry to decision commit",
    buckets=_E2E_BUCKETS,
)
STREAM_DEPTH = Gauge("fraudflow_stream_depth", "Entries currently in the stream")
STREAM_PENDING = Gauge(
    "fraudflow_stream_pending", "Delivered but unacknowledged messages"
)
MODEL_VERSION = Gauge(
    "fraudflow_model_loaded", "Currently loaded model (1 = active)", ["version"]
)


def serve() -> None:
    start_http_server(METRICS_PORT)
