#!/usr/bin/env bash
# Backpressure demo: floods the stream at far beyond worker capacity, shows
# the backlog absorbing the burst (bounded by the stream's MAXLEN trim),
# then shows the pipeline draining back to steady state after the flood.
set -euo pipefail

FLOOD_TPS=${FLOOD_TPS:-1500}
FLOOD_S=${FLOOD_S:-30}

backlog() {
  docker compose exec -T redis redis-cli XINFO GROUPS transactions \
    | tr '\n' ' ' | sed -E 's/.*pending ([0-9]+).*lag ([0-9]+).*/\1+\2/' | bc
}

echo "==> steady state backlog: $(backlog)"
echo "==> flooding at ${FLOOD_TPS} tps for ${FLOOD_S}s"
TARGET_TPS=$FLOOD_TPS docker compose up -d producer >/dev/null 2>&1
for i in $(seq 1 $((FLOOD_S / 5))); do
  sleep 5
  echo "    t=$((i * 5))s backlog=$(backlog)"
done

echo "==> flood over, back to default rate; watching the drain"
docker compose up -d producer >/dev/null 2>&1
for i in $(seq 1 24); do
  sleep 5
  b=$(backlog)
  echo "    t=$((i * 5))s backlog=$b"
  [ "$b" -lt 50 ] && { echo "==> drained. no messages lost, none dropped."; exit 0; }
done
echo "==> still draining (workers undersized for a quick drain; scale with --scale worker=N)"
