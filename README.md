# FraudFlow — real-time fraud detection pipeline

[![CI](https://github.com/n6m9n/fraudflow/actions/workflows/ci.yml/badge.svg)](https://github.com/n6m9n/fraudflow/actions/workflows/ci.yml)

Transactions arrive as a continuous stream. Each one gets per-user features
computed online, is scored by an ML model in single-digit milliseconds, and
is allowed, blocked, or routed to human review. Reviewer labels feed back
into retraining, and workers hot-swap the new model without a restart. The
whole thing runs as independently restartable services with metrics,
structured logging, and load-test numbers measured honestly.

## Architecture

```
producer ──▶ Redis Stream ──▶ scoring workers ──▶ decision ──▶ Postgres
             (consumer            │    ▲                          │
              group)              ▼    │                          │
                            Redis feature store                   │
                            (rolling per-user stats)              │
                                                                  ▼
   off the hot path:   review dashboard (React/FastAPI) ──▶ labels
                       labels + stored features ──▶ trainer ──▶ model volume
                       model volume ──(hot reload)──▶ workers
                       Prometheus ──▶ Grafana
```

The critical path — producer → stream → worker → features → model →
decision — is the only latency-sensitive part. Review, retraining, and
metrics all happen off it.

## Delivery semantics

- **At-least-once**: workers consume via a Redis Streams consumer group and
  ack only after the batch commits to Postgres. A worker killed mid-batch
  leaves its messages pending; another worker reclaims them via `XAUTOCLAIM`
  after 30s idle. Verified by SIGKILLing workers mid-stream (`scripts/e2e_check.sh`).
- **Idempotent**: redeliveries dedupe on the `transaction_id` primary key,
  and the feature store skips history updates for transactions it has
  already folded in — at-least-once never double-counts.
- **Backpressure**: when producers outpace workers, the stream buffers
  (bounded by an approximate `MAXLEN` trim at 100k); the backlog drains once
  load subsides (`scripts/demo_backpressure.sh`).

## The ML loop

Features are computed from user history *before* the transaction joins that
history (no leakage), stored with each decision, and read back verbatim at
training time (no train/serve skew). The trainer prefers human review labels
over synthetic ground truth, records holdout metrics in a model registry
table, and publishes the model atomically to a shared volume; workers poll
mtime and hot-reload within seconds. Until a first model exists the pipeline
allows everything and collects training data — cold start is explicit, not
an error.

Per-transaction features: amount z-score vs the user's running mean/std,
transaction counts in 60s/24h windows, new-merchant flag, seconds since
last transaction, history depth.

Injected fraud arrives as **campaigns**, the way it does in production, not
as independent outliers: single-purchase blowouts (6–10σ), card-testing runs
(tiny probe charges at an unfamiliar merchant, then escalating cash-outs),
and account-takeover sprees (several individually plausible 2–4σ purchases
at merchants the victim never uses, in quick succession). The probe charges
are invisible by amount alone — catching them requires the velocity
features, which is the point.

## Run it

```bash
docker compose up -d --build
open http://localhost:8000     # review dashboard
open http://localhost:3000     # Grafana (anonymous admin)
open http://localhost:9090     # Prometheus

make stats                     # stream depth, pending, row counts
make retrain                   # train + publish from accumulated labels
make scale-workers N=3
./scripts/e2e_check.sh         # kill-worker recovery check
./scripts/demo_backpressure.sh # flood-and-drain demo
./scripts/loadtest.sh          # ramp load test (prints the table below)
```

Reviewing: the dashboard lists flagged transactions with the features that
triggered them ("4.2σ above user's usual spend · new merchant"). Mark them
Fraud or Legit, then `make retrain` — the worker logs show the new model
version load, and the registry records how many human labels it consumed.

## Measured performance

Everything (all services, Redis, Postgres, Prometheus) on one 4-vCPU / 4 GB
Linux VM; single scoring worker; measured from committed decisions over 60s
windows, not from producer intentions. Scoring latency = feature computation
+ inference per transaction; e2e = transaction creation → decision commit.

| target tps | achieved | score p50 | score p99 | e2e p50 | e2e p99 | backlog at end |
|---:|---:|---:|---:|---:|---:|---:|
| 25 | 25.2 | 3.7 ms | 41.9 ms | 5 ms | 61 ms | 0 |
| 100 | 100.4 | 1.9 ms | 13.2 ms | 2 ms | 66 ms | 3 |
| 400 | 399.8 | 1.1 ms | 3.9 ms | 1 ms | 73 ms | 22 |
| 600 | 600.7 | 1.1 ms | 4.0 ms | 2 ms | 95 ms | 5 |
| 900 | 888.0 | 0.6 ms | 2.3 ms | 2 ms | 120 ms | 14 |
| 1300 | 1231.3 | 0.5 ms | 1.7 ms | 3 ms | 197 ms | 382 (growing) |

Headline: **~600 tx/s sustained with end-to-end p99 under 100 ms; graceful
degradation to ~1,200 tx/s (p99 ≈ 200 ms), beyond which excess load buffers
in the stream rather than being dropped.** Per-transaction cost *falls* as
load rises because consumer-group batches amortize Redis round-trips and
vectorized inference.

Honest caveats: past ~900 tx/s the single-process producer is itself near
its ceiling, and adding workers on the same host doesn't help — the VM's 4
CPUs saturate (2 workers at 1,300 tps ≈ 1 worker). The consumer-group design
scales workers horizontally across hosts; these numbers are what one small
box does.

## Observability

Every service exposes `/metrics`: scoring and e2e latency histograms,
decision counters by outcome, stream depth and unacked gauges, active model
version. Prometheus discovers scaled worker replicas through compose DNS, so
`--scale worker=3` needs no config change. A provisioned Grafana dashboard
shows throughput, p50/p99 latencies, decision mix, queue depth, and flag
rate. Logs are single-line JSON with the transaction id as a correlation
field from producer to decision to label.

## Tests & CI

`services/tests/` covers the generator (determinism, fraud-rate bounds),
the feature store (window semantics, per-user isolation, redelivery dedupe,
zero-variance edge case), and the scorer (thresholds, cold start, hot
reload). GitHub Actions runs ruff + pytest, then brings up the full compose
stack and runs the crash-recovery integration check.

```bash
cd services && pip install -r requirements-dev.txt
ruff check . && pytest
```

## Deploying

The stack is a single `docker compose up -d --build` on any Linux VM
(2 vCPU / 4 GB is enough at demo rates). Expose 8000 (dashboard) publicly;
keep 9090/3000 behind a firewall or reverse-proxy auth. For a free public
URL: an e2-small on GCP free tier, a t3.small on AWS, or a Fly.io machine
running the compose services individually. Postgres and Redis persist to
named volumes; back them up with `docker compose exec postgres pg_dump`.

## Stack

FastAPI · Redis Streams (chosen over Kafka for operational simplicity at
this scale — consumer groups, acks, and replay without a broker cluster) ·
Redis sorted sets/hashes (online feature store) · Postgres (transactions,
decisions, labels, model registry) · scikit-learn HistGradientBoosting ·
React + Vite (review dashboard) · Prometheus + Grafana · Docker Compose ·
GitHub Actions
