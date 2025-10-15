"""Producer: emits synthetic transactions onto the Redis Stream at TARGET_TPS.

The stream is trimmed with an approximate MAXLEN so Redis memory is bounded;
consumer groups mean slow consumers buffer inside the stream rather than
slowing the producer down (backpressure by buffering, up to the trim limit).
"""

import signal
import time

import redis

from . import config, metrics
from .logging_setup import get_logger
from .transactions import TransactionGenerator

log = get_logger("producer")


def main() -> None:
    cfg = config.load()
    metrics.serve()
    r = redis.Redis.from_url(cfg.redis_url, decode_responses=True)
    gen = TransactionGenerator(cfg.n_users, cfg.n_merchants, cfg.fraud_rate, cfg.rng_seed)

    running = True

    def stop(signum, frame):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    log.info("producer starting", extra={"target_tps": cfg.target_tps, "stream": cfg.stream_key})

    interval = 1.0 / cfg.target_tps
    sent = 0
    window_start = time.monotonic()
    next_send = time.monotonic()

    while running:
        txn = gen.next()
        r.xadd(cfg.stream_key, txn.to_stream_fields(), maxlen=cfg.stream_maxlen, approximate=True)
        metrics.PRODUCED.inc()
        sent += 1

        if sent % 500 == 0:
            now = time.monotonic()
            log.info(
                "produced",
                extra={
                    "count": sent,
                    "actual_tps": round(500 / (now - window_start), 1),
                    "txn_id": txn.transaction_id,
                },
            )
            window_start = now

        next_send += interval
        delay = next_send - time.monotonic()
        if delay > 0:
            time.sleep(delay)
        else:
            # Producer can't keep up with the target rate; don't accumulate debt.
            next_send = time.monotonic()

    log.info("producer stopped", extra={"total_sent": sent})


if __name__ == "__main__":
    main()
