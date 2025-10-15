#!/usr/bin/env bash
# End-to-end integration check: data flows, and a SIGKILLed worker loses nothing.
# Assumes the stack is already up (docker compose up -d --build).
set -euo pipefail

pg_count() {
  docker compose exec -T postgres psql -U fraud -d fraud -tc \
    "SELECT count(*) FROM transactions" | tr -d '[:space:]'
}

wait_for_growth() { # wait until pg count exceeds $1 (timeout 60s)
  local target=$1 i
  for i in $(seq 1 60); do
    [ "$(pg_count)" -gt "$target" ] && return 0
    sleep 1
  done
  echo "FAIL: postgres count stuck at $(pg_count), wanted > $target" >&2
  exit 1
}

echo "==> waiting for pipeline to flow"
start=$(pg_count)
wait_for_growth "$start"
echo "    flowing ($(pg_count) rows)"

echo "==> killing worker mid-stream (SIGKILL)"
docker compose kill worker
sleep 10
dead_count=$(pg_count)

echo "==> restarting worker"
docker compose up -d worker
wait_for_growth "$dead_count"

echo "==> checking recovery: pending drains to zero, decisions keep pace"
for i in $(seq 1 60); do
  pending=$(docker compose exec -T redis redis-cli XPENDING transactions scorers \
    | head -1 | tr -d '[:space:]')
  [ "$pending" = "0" ] && break
  sleep 1
done
[ "$pending" = "0" ] || { echo "FAIL: $pending messages still pending" >&2; exit 1; }

# Same snapshot: txn + decision are committed atomically, so the gap is 0
gap=$(docker compose exec -T postgres psql -U fraud -d fraud -tc \
  "SELECT (SELECT count(*) FROM transactions) - (SELECT count(*) FROM decisions)" \
  | tr -d '[:space:]')
[ "$gap" = "0" ] || {
  echo "FAIL: $gap transactions have no decision" >&2
  exit 1
}

echo "==> checking API"
curl -sf localhost:8000/healthz >/dev/null
curl -sf localhost:8000/api/stats >/dev/null

echo "PASS: end-to-end flow, crash recovery, and API all healthy"
