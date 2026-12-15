#!/usr/bin/env bash
# Crash test: kill -9 the worker in the middle of a payment, restart it, and
# measure how long the order takes to finish. The result backs the
# WORKER_RESTART_TIME / RecoveryBudget part of the grace time.
#
# Needs: the Temporal dev server and the API server running, and NO other
# worker running (this script starts and kills its own worker).
#
#   ./scripts/chaos-payment.sh            # restart the worker 3s after the kill
#   RESTART_DELAY=15 ./scripts/chaos-payment.sh
set -euo pipefail

API=${API:-http://127.0.0.1:8080}
FLIGHT=${FLIGHT:-LY315}
RESTART_DELAY=${RESTART_DELAY:-3}
ROOT=$(cd "$(dirname "$0")/.." && pwd)
OUT="$ROOT/.chaos"
mkdir -p "$OUT" "$ROOT/bin"
export TEMPORAL_ENCRYPTION_KEY_FILE=${TEMPORAL_ENCRYPTION_KEY_FILE:-$ROOT/.secrets/temporal-encryption.keys}

now() { python3 -c 'import time; print(f"{time.time():.3f}")'; }
elapsed() { python3 -c "print(f'{$2 - $1:.1f}')"; }
uuid() { python3 -c 'import uuid; print(uuid.uuid4())'; }

for cmd in curl jq python3 go; do command -v "$cmd" >/dev/null || { echo "missing: $cmd"; exit 1; }; done
[ -r "$TEMPORAL_ENCRYPTION_KEY_FILE" ] || { echo "no encryption key at $TEMPORAL_ENCRYPTION_KEY_FILE (run: make keys)"; exit 1; }
curl -fsS "$API/readyz" >/dev/null || { echo "API not ready at $API (start: make temporal, make server)"; exit 1; }
if pgrep -f "cmd/worker|bin/worker|go-build.*/worker" >/dev/null; then
  echo "Another worker is running. Stop it first so the kill really stops all workers."; exit 1
fi

echo "▶ building worker"
go build -o "$ROOT/bin/worker" "$ROOT/cmd/worker"

WPID=""
start_worker() {
  # Deterministic payment for the test: no random failures, 4s per attempt,
  # so the kill lands while attempt 1 is running.
  PAYMENT_FAILURE_RATE=0 PAYMENT_SLOW_SHARE=0 PAYMENT_LATENCY=4s \
    "$ROOT/bin/worker" >>"$OUT/worker.log" 2>&1 &
  WPID=$!
}
cleanup() { [[ -n "$WPID" ]] && kill "$WPID" 2>/dev/null || true; }
trap cleanup EXIT

: >"$OUT/worker.log"
start_worker
sleep 2

CREATED=$(curl -fsS -X POST "$API/api/orders" -H 'Content-Type: application/json' -H "Idempotency-Key: $(uuid)" \
  -d "{\"flightId\":\"$FLIGHT\"}")
ORDER=$(jq -r .orderId <<<"$CREATED")
AUTH="Authorization: Bearer $(jq -r .accessToken <<<"$CREATED")" # the order's access token
echo "▶ order $ORDER on $FLIGHT"
SEAT=$(curl -fsS "$API/api/flights/$FLIGHT/seats" | jq -r '[.seats[] | select(.status=="free")][0].id')
curl -fsS -X PUT "$API/api/orders/$ORDER/seats" -H "$AUTH" -H 'Content-Type: application/json' -H "Idempotency-Key: $(uuid)" \
  -d "{\"legs\":[{\"flightId\":\"$FLIGHT\",\"seats\":[\"$SEAT\"]}]}" >/dev/null
echo "▶ holding seat $SEAT, paying"
curl -fsS -X POST "$API/api/orders/$ORDER/payment" -H "$AUTH" -H 'Content-Type: application/json' -H "Idempotency-Key: $(uuid)" \
  -d '{"code":"12345"}' >/dev/null

sleep 1
KILLED_AT=$(now)
kill -9 "$WPID"
echo "💥 worker killed (kill -9) during payment attempt 1"
sleep "$RESTART_DELAY"
start_worker
RESTARTED_AT=$(now)
echo "▶ worker restarted after ${RESTART_DELAY}s"

STATUS=""
for _ in $(seq 1 180); do
  STATUS=$(curl -fsS -H "$AUTH" "$API/api/orders/$ORDER" | jq -r .status || true)
  case "$STATUS" in CONFIRMED|EXPIRED|FAILED|CANCELLED) break ;; esac
  sleep 0.5
done
DONE_AT=$(now)

echo
echo "Result: $STATUS"
echo "  kill → worker back:    $(elapsed "$KILLED_AT" "$RESTARTED_AT")s"
echo "  kill → order finished: $(elapsed "$KILLED_AT" "$DONE_AT")s"
echo "  (Temporal noticed the lost attempt when its heartbeats stopped (2s heartbeat timeout,"
echo "   instead of waiting out the 10s attempt timeout) and retried it on the new worker; the"
echo "   crashed attempt counted as one of the 3 tries. Up to ~5s more go to Temporal moving the"
echo "   workflow off the dead worker's sticky queue. Both are inside the recovery budget.)"
echo "  Worker log: $OUT/worker.log   History: http://localhost:8233/namespaces/default/workflows/order-$ORDER"
[[ "$STATUS" == "CONFIRMED" ]]
