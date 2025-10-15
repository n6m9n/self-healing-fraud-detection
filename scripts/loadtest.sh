#!/usr/bin/env bash
# Ramp load test. Drives the producer at increasing target rates and reports,
# per step: achieved scoring throughput, scoring latency percentiles
# (feature computation + inference), end-to-end latency percentiles
# (txn creation → decision commit), and the consumer backlog at step end
# (stream lag + unacked). Measured from committed decisions, not intentions.
#
#   WORKERS=3 RATES="100 200 400" ./scripts/loadtest.sh
set -euo pipefail

RATES=(${RATES:-25 50 100 200 400})
STEP_S=${STEP_S:-60}
WARMUP_S=${WARMUP_S:-15}
WORKERS=${WORKERS:-1}

psql_t() {
  docker compose exec -T postgres psql -U fraud -d fraud -tAc "$1"
}

backlog() {
  docker compose exec -T redis redis-cli XINFO GROUPS transactions \
    | tr '\n' ' ' | sed -E 's/.*pending ([0-9]+).*lag ([0-9]+).*/\1+\2/' | bc
}

echo "workers=$WORKERS step=${STEP_S}s warmup=${WARMUP_S}s"
docker compose up -d --scale worker="$WORKERS" worker >/dev/null 2>&1

echo
echo "| target tps | achieved tps | score p50 ms | score p99 ms | e2e p50 ms | e2e p99 ms | backlog |"
echo "|---:|---:|---:|---:|---:|---:|---:|"

for rate in "${RATES[@]}"; do
  TARGET_TPS=$rate docker compose up -d producer >/dev/null 2>&1
  sleep "$WARMUP_S"
  t0=$(psql_t "SELECT now()")
  sleep "$STEP_S"
  row=$(psql_t "
    SELECT round(count(*)::numeric / $STEP_S, 1)
        || ' | ' || round(percentile_cont(0.5) WITHIN GROUP (ORDER BY latency_ms)::numeric, 1)
        || ' | ' || round(percentile_cont(0.99) WITHIN GROUP (ORDER BY latency_ms)::numeric, 1)
        || ' | ' || round((percentile_cont(0.5) WITHIN GROUP
             (ORDER BY EXTRACT(EPOCH FROM scored_at - txn_time)))::numeric * 1000, 0)
        || ' | ' || round((percentile_cont(0.99) WITHIN GROUP
             (ORDER BY EXTRACT(EPOCH FROM scored_at - txn_time)))::numeric * 1000, 0)
    FROM decisions d JOIN transactions t USING (transaction_id)
    WHERE scored_at > '$t0'")
  echo "| $rate | $row | $(backlog) |"
done

# settle back to the default rate
docker compose up -d producer >/dev/null 2>&1
echo
echo "done — producer reset to default TARGET_TPS"
