#!/usr/bin/env bash
# End-to-end 3-broker (RF=3, min.insync.replicas=2) benchmark & resilience suite:
#   1. Starts e2e/compose.rf3.yaml (kafka-1..3 on localhost:29091..29093)
#   2. Builds & starts orders, payments, gateway, bridge-orders, bridge-payments, deriver-orders
#   3. Verifies checkStateConfig passes with RF=3, min.insync.replicas=2, zero single-broker warnings
#   4. Runs cmd/latency at c=1 and c=8
#   5. Kills kafka-3 (SIGKILL) mid-flight during keyed payment charges and verifies
#      zero double-debits plus continued availability on 2/3 ISR brokers
set -euo pipefail
cd "$(dirname "$0")/.."

COMPOSE_FILE="e2e/compose.rf3.yaml"
BROKERS="localhost:29091,localhost:29092,localhost:29093"

free_port() {
  python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()'
}

GW_PORT="${GW_PORT:-$(free_port)}"
GW_ADMIN_PORT="${GW_ADMIN_PORT:-$(free_port)}"
ORDERS_PORT="${ORDERS_PORT:-$(free_port)}"
PAYMENTS_PORT="${PAYMENTS_PORT:-$(free_port)}"
BRIDGE_ORDERS_ADMIN="${BRIDGE_ORDERS_ADMIN:-$(free_port)}"
BRIDGE_PAYMENTS_ADMIN="${BRIDGE_PAYMENTS_ADMIN:-$(free_port)}"

BENCH_SAMPLES="${BENCH_SAMPLES:-400}"
BENCH_WARMUP="${BENCH_WARMUP:-50}"

WORK="$(mktemp -d "${TMPDIR:-/tmp}/hok-rf3.XXXXXX")"
PIDS=()

step() { printf '\n\033[1;34m━━ %s\033[0m\n' "$*"; }
note() { printf '\033[2m%s\033[0m\n' "$*"; }
fail() { printf '\033[1;31mFAIL: %s\033[0m\n' "$*" >&2; exit 1; }

cleanup() {
  local code=$?
  set +e
  note "Cleaning up RF=3 processes and containers..."
  for pid in "${PIDS[@]:-}"; do
    if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
      kill "$pid" 2>/dev/null || true
    fi
  done
  for pid in "${PIDS[@]:-}"; do
    [ -n "$pid" ] && wait "$pid" 2>/dev/null || true
  done
  docker compose -f "$COMPOSE_FILE" down -v --remove-orphans >/dev/null 2>&1 || true
  rm -rf "$WORK"
  exit "$code"
}
trap cleanup EXIT INT TERM

load_env_files() {
  set -a
  for f in "$@"; do
    # shellcheck disable=SC1090
    . "$f"
  done
  set +a
}

wait_http() {
  local url=$1 label=$2 log_file=${3:-} deadline=$((SECONDS + 45))
  until curl -sf "$url" >/dev/null 2>&1; do
    if [ "$SECONDS" -ge "$deadline" ]; then
      [ -n "$log_file" ] && [ -f "$log_file" ] && cat "$log_file" >&2
      fail "timed out waiting for $label ($url)"
    fi
    sleep 0.2
  done
}

debit_count() {
  local acct=$1
  curl -sf "http://127.0.0.1:${PAYMENTS_PORT}/accounts/${acct}" \
    | sed -n 's/.*"debitCount":\([0-9][0-9]*\).*/\1/p'
}

step "1. Starting 3-broker KRaft cluster (RF=3, min.insync.replicas=2)"
docker compose -f "$COMPOSE_FILE" down -v --remove-orphans >/dev/null 2>&1 || true
docker compose -f "$COMPOSE_FILE" up -d --wait

# Wait until all 3 brokers are registered in cluster metadata.
deadline=$((SECONDS + 45))
until [ "$(docker compose -f "$COMPOSE_FILE" exec -T kafka-1 \
  /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server kafka-1:9092 2>/dev/null \
  | grep -c 'id: [123] ' || true)" -eq 3 ]; do
  if [ "$SECONDS" -ge "$deadline" ]; then
    fail "3 brokers did not register in cluster metadata in time"
  fi
  sleep 0.5
done
note "All 3 KRaft brokers (localhost:29091, localhost:29092, localhost:29093) healthy and in quorum."

step "2. Building binaries and starting stack against all 3 brokers"
mkdir -p "$WORK/bin" "$WORK/logs"
for cmd in orders payments gateway bridge deriver latency devtoken; do
  go build -o "$WORK/bin/$cmd" "./cmd/$cmd"
done

TOKEN="$(
  load_env_files deploy/dev-idp.env
  "$WORK/bin/devtoken" -app rf3-bench
)"

(
  export ADDR="127.0.0.1:${ORDERS_PORT}"
  exec "$WORK/bin/orders"
) >"$WORK/logs/orders.log" 2>&1 &
PIDS+=($!)

(
  export ADDR="127.0.0.1:${PAYMENTS_PORT}"
  exec "$WORK/bin/payments"
) >"$WORK/logs/payments.log" 2>&1 &
PIDS+=($!)

wait_http "http://127.0.0.1:${ORDERS_PORT}/orders" "orders" "$WORK/logs/orders.log"
wait_http "http://127.0.0.1:${PAYMENTS_PORT}/accounts/probe" "payments" "$WORK/logs/payments.log"

(
  load_env_files deploy/gateway-signing.env deploy/trusted-keys.env deploy/gateway.env
  export KAFKA_BROKERS="$BROKERS"
  export ADDR="127.0.0.1:${GW_PORT}"
  export HOK_ADMIN_ADDR="127.0.0.1:${GW_ADMIN_PORT}"
  export HOK_GATEWAY_INSTANCE="gw-rf3-1"
  export HOK_SERVICES="orders=http://127.0.0.1:${ORDERS_PORT},payments=http://127.0.0.1:${PAYMENTS_PORT}"
  export HOK_REQUEST_TIMEOUT="15s"
  exec "$WORK/bin/gateway"
) >"$WORK/logs/gateway.log" 2>&1 &
PIDS+=($!)

(
  load_env_files deploy/bridge-signing.env deploy/trusted-keys.env
  export KAFKA_BROKERS="$BROKERS"
  export HOK_SERVICE="orders"
  export HOK_BRIDGE_INSTANCE="bridge-orders-rf3"
  export HOK_UPSTREAM="http://127.0.0.1:${ORDERS_PORT}"
  export HOK_ADMIN_ADDR="127.0.0.1:${BRIDGE_ORDERS_ADMIN}"
  exec "$WORK/bin/bridge"
) >"$WORK/logs/bridge-orders.log" 2>&1 &
PIDS+=($!)

(
  load_env_files deploy/bridge-signing.env deploy/trusted-keys.env
  export KAFKA_BROKERS="$BROKERS"
  export HOK_SERVICE="payments"
  export HOK_BRIDGE_INSTANCE="bridge-payments-rf3"
  export HOK_UPSTREAM="http://127.0.0.1:${PAYMENTS_PORT}"
  export HOK_ADMIN_ADDR="127.0.0.1:${BRIDGE_PAYMENTS_ADMIN}"
  exec "$WORK/bin/bridge"
) >"$WORK/logs/bridge-payments.log" 2>&1 &
PIDS+=($!)

(
  load_env_files deploy/trusted-keys.env
  export KAFKA_BROKERS="$BROKERS"
  export HOK_SERVICE="orders"
  export HOK_DERIVER_INSTANCE="deriver-orders-rf3"
  exec "$WORK/bin/deriver"
) >"$WORK/logs/deriver-orders.log" 2>&1 &
PIDS+=($!)

wait_http "http://127.0.0.1:${GW_ADMIN_PORT}/readyz" "gateway /readyz" "$WORK/logs/gateway.log"
wait_http "http://127.0.0.1:${BRIDGE_ORDERS_ADMIN}/readyz" "bridge-orders /readyz" "$WORK/logs/bridge-orders.log"
wait_http "http://127.0.0.1:${BRIDGE_PAYMENTS_ADMIN}/readyz" "bridge-payments /readyz" "$WORK/logs/bridge-payments.log"

# Wait until both bridges have opened their assigned partitions (running checkStateConfig on open).
for svc in orders payments; do
  deadline=$((SECONDS + 45))
  until [ "$(grep -c '"partition ready"' "$WORK/logs/bridge-${svc}.log" || true)" -ge 6 ]; do
    if [ "$SECONDS" -ge "$deadline" ]; then
      cat "$WORK/logs/bridge-${svc}.log" >&2
      fail "bridge-${svc} did not open all 6 partitions"
    fi
    sleep 0.2
  done
done

step "3. Verifying RF=3, min.insync.replicas=2, and zero single-broker warnings"
for svc in orders payments; do
  desc="$(docker compose -f "$COMPOSE_FILE" exec -T kafka-1 \
    /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:9092 \
    --describe --topic "http.bridge-state.${svc}")"
  echo "$desc" | head -n 2
  echo "$desc" | grep -qE 'ReplicationFactor:[[:space:]]*3' \
    || fail "http.bridge-state.${svc} does not have ReplicationFactor=3"
  echo "$desc" | grep -q 'min.insync.replicas=2' \
    || fail "http.bridge-state.${svc} missing min.insync.replicas=2"
  echo "$desc" | grep -q 'cleanup.policy=compact' \
    || fail "http.bridge-state.${svc} missing cleanup.policy=compact"

  if grep -q 'single-broker cluster' "$WORK/logs/bridge-${svc}.log"; then
    fail "bridge-${svc} emitted unexpected single-broker cluster warning on 3-broker cluster"
  fi
  if grep -q 'dedup state identity broken' "$WORK/logs/bridge-${svc}.log"; then
    fail "bridge-${svc} reported a state durability or identity failure"
  fi
done
note "checkStateConfig verified: RF=3, min.insync.replicas=2, cleanup.policy=compact, 0 single-broker warnings."

step "4. Latency benchmark on 3-broker RF=3 cluster (c=1 and c=8)"
"$WORK/bin/latency" \
  -direct "http://127.0.0.1:${ORDERS_PORT}" \
  -gateway "http://127.0.0.1:${GW_PORT}" \
  -token "$TOKEN" \
  -n "$BENCH_SAMPLES" \
  -warmup "$BENCH_WARMUP" \
  -c 1

"$WORK/bin/latency" \
  -direct "http://127.0.0.1:${ORDERS_PORT}" \
  -gateway "http://127.0.0.1:${GW_PORT}" \
  -token "$TOKEN" \
  -n "$BENCH_SAMPLES" \
  -warmup "$BENCH_WARMUP" \
  -c 8

step "5. Mid-flight broker kill (kafka-3) during keyed payment charges"
MID_TOTAL=40
MID_WORKERS=4
mkdir -p "$WORK/results"

charge_once() {
  local key=$1 acct=$2 out=$3
  curl -s -o "$out" -w '%{http_code}' \
    -H 'Host: payments' \
    -H "Authorization: Bearer $TOKEN" \
    -H 'Content-Type: application/json' \
    -H "Idempotency-Key: $key" \
    -d "{\"accountId\":\"$acct\",\"amountCents\":500,\"currency\":\"EUR\"}" \
    "http://127.0.0.1:${GW_PORT}/charges" || echo "000"
}

run_keyed_charge() {
  local idx=$1 prefix=$2
  local acct="${prefix}-acct-${idx}"
  local key="${prefix}-key-${idx}"
  local out="$WORK/results/${prefix}-${idx}.body"
  local code="000"

  # Retry with the SAME Idempotency-Key across transient broker-failover 503/504s.
  for _ in 1 2 3 4 5 6 7 8; do
    code="$(charge_once "$key" "$acct" "$out")"
    case "$code" in
      201|502) break ;; # 201 succeeded; 502 outcome_unknown cleanly withholds re-execution
      *) sleep 0.4 ;;
    esac
  done
  # Send a second request with the exact same Idempotency-Key to exercise dedup replay.
  local replay_code
  replay_code="$(charge_once "$key" "$acct" "$out.replay")"
  printf '%s %s %s\n' "$acct" "$code" "$replay_code" >"$WORK/results/${prefix}-${idx}.status"
}

worker_pids=()
for w in $(seq 0 $((MID_WORKERS - 1))); do
  (
    for i in $(seq 1 "$MID_TOTAL"); do
      if [ $((i % MID_WORKERS)) -eq "$w" ]; then
        run_keyed_charge "$i" "mid"
        sleep 0.05
      fi
    done
  ) &
  worker_pids+=($!)
done

sleep 0.6
note "Killing kafka-3 (SIGKILL) while keyed payment charges are in flight..."
docker compose -f "$COMPOSE_FILE" kill -s KILL kafka-3 >/dev/null

for wp in "${worker_pids[@]}"; do
  wait "$wp"
done

note "Running post-failover availability wave on surviving 2/3 ISR brokers (kafka-1, kafka-2)..."
POST_TOTAL=16
for i in $(seq 1 "$POST_TOTAL"); do
  run_keyed_charge "$i" "post"
done

# Audit every single account in payments B's ground-truth ledger.
mid_201=0
mid_502=0
for i in $(seq 1 "$MID_TOTAL"); do
  read -r acct code replay_code <"$WORK/results/mid-${i}.status"
  debits="$(debit_count "$acct")"
  [ -n "$debits" ] || fail "unable to query ledger for $acct"
  if [ "$debits" -gt 1 ]; then
    fail "DOUBLE DEBIT on $acct: debitCount=$debits (code=$code replay=$replay_code)"
  fi
  case "$code" in
    201)
      [ "$debits" -eq 1 ] || fail "$acct returned 201 but debitCount=$debits"
      [ "$replay_code" = "201" ] || fail "$acct replay returned $replay_code, want 201"
      mid_201=$((mid_201 + 1))
      ;;
    502)
      mid_502=$((mid_502 + 1))
      ;;
    *)
      fail "$acct settled with unexpected HTTP status $code (debits=$debits)"
      ;;
  esac
done

post_201=0
for i in $(seq 1 "$POST_TOTAL"); do
  read -r acct code replay_code <"$WORK/results/post-${i}.status"
  debits="$(debit_count "$acct")"
  if [ "$code" != "201" ] || [ "$replay_code" != "201" ]; then
    fail "post-failover charge $acct failed availability check: code=$code replay=$replay_code"
  fi
  if [ "$debits" -ne 1 ]; then
    fail "post-failover charge $acct expected debitCount=1, got $debits"
  fi
  post_201=$((post_201 + 1))
done

note "Mid-flight chaos batch: ${mid_201}/${MID_TOTAL} 201 Created, ${mid_502}/${MID_TOTAL} 502 OutcomeUnknown, 0 double-debits."
note "Post-failover 2/3 ISR batch: ${post_201}/${POST_TOTAL} 201 Created + idempotent replay, 0 double-debits."

step "6. Bridge Prometheus telemetry snapshot (/metrics)"
curl -sf "http://127.0.0.1:${BRIDGE_PAYMENTS_ADMIN}/metrics" \
  | grep -E '^hok_bridge_(commands_total|replays_total|dropped_total|dedup_entries|phase_duration_seconds_count)'

step "PASS: 3-broker RF=3 durability, latency, telemetry, and broker-loss resilience verified."
