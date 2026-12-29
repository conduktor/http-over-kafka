#!/usr/bin/env bash
# End-to-end Multipoint HTTP-over-Kafka + Conduktor Gateway live demo.
#
# Demonstrates:
#   1. Plain HTTP POST /orders -> hok-gateway -> Conduktor Gateway -> hok-bridge -> orders -> hok-deriver -> orders.events
#   2. Conduktor Gateway Admin API (/gateway/v2/interceptor) enforcing OpenAPI-derived JSON Schema & dynamic PII masking
#   3. Multipoint consumption of the EXACT same orders.events partition & offset:
#        - fulfillment principal receives cleartext customerId ("cus_alice_vip_9921")
#        - ai-agent principal receives masked customerId ("******************") while id & items remain readable
#   4. Declarative GitOps manifest generation via `hok conduktor api/orders.openapi.yaml`

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
COMPOSE_FILE="${SCRIPT_DIR}/compose.yaml"

export HOK_PORT="${HOK_PORT:-18080}"
export HOK_ADMIN_PORT="${HOK_ADMIN_PORT:-19080}"
export GW_KAFKA_PORT="${GW_KAFKA_PORT:-16969}"
export GW_ADMIN_PORT="${GW_ADMIN_PORT:-18888}"
export CONSOLE_PORT="${CONSOLE_PORT:-18088}"

export GW_ADMIN_URL="http://localhost:${GW_ADMIN_PORT}"
export GW_AUTH="admin:conduktor"
HOK_URL="http://localhost:${HOK_PORT}"
HOK_ADMIN_URL="http://localhost:${HOK_ADMIN_PORT}"

banner() {
  printf '\n========================================================================\n'
  printf '  %s\n' "$1"
  printf '========================================================================\n'
}

compose() {
  docker compose -f "${COMPOSE_FILE}" "$@"
}

if [[ "${DEMO_SKIP_UP:-0}" != "1" ]]; then
  banner "Booting HTTP-over-Kafka + Conduktor Gateway stack"
  compose up -d --build
fi

banner "Waiting for Conduktor Gateway & HTTP-over-Kafka readiness"
for i in $(seq 1 60); do
  if curl -sf -u "${GW_AUTH}" "${GW_ADMIN_URL}/gateway/v2/interceptor" >/dev/null 2>&1 && \
     curl -sf "${HOK_ADMIN_URL}/readyz" >/dev/null 2>&1; then
    break
  fi
  if [[ "$i" -eq 60 ]]; then
    echo "ERROR: timed out waiting for Conduktor Gateway or hok-gateway readiness" >&2
    compose ps >&2
    exit 1
  fi
  sleep 2
done

# Wait until hok-bridge-orders and hok-deriver-orders have provisioned topics via Conduktor Gateway.
compose exec -T kafka bash -es <<'SH'
cat > /tmp/admin.properties <<EOF
security.protocol=SASL_PLAINTEXT
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="admin" password="admin-secret";
EOF
for i in $(seq 1 30); do
  topics="$(/opt/kafka/bin/kafka-topics.sh --bootstrap-server conduktor-gateway:6969 --command-config /tmp/admin.properties --list 2>/dev/null || true)"
  if echo "$topics" | grep -qx "http.bridge-layout.orders" && echo "$topics" | grep -qx "orders.events"; then
    exit 0
  fi
  sleep 1
done
echo "ERROR: timed out waiting for orders.events and bridge layout topics" >&2
exit 1
SH
echo "Ready: hok-gateway (${HOK_URL}) -> conduktor-gateway:6969 -> kafka:29092"

# Map external SASL principals to GatewayServiceAccounts so username-scoped interceptors match cleanly.
for principal in fulfillment ai-agent; do
  curl -sf -u "${GW_AUTH}" -X PUT "${GW_ADMIN_URL}/gateway/v2/service-account" \
    -H "Content-Type: application/json" \
    -d "{
      \"apiVersion\": \"gateway/v2\",
      \"kind\": \"GatewayServiceAccount\",
      \"metadata\": { \"name\": \"${principal}\" },
      \"spec\": { \"type\": \"EXTERNAL\", \"externalNames\": [\"${principal}\"] }
    }" >/dev/null
done

# Step 1: Generate GitOps & Gateway manifests via `hok conduktor` and install Interceptors FIRST
banner "Step 1: Generate & Install Gateway Interceptors from OpenAPI (hok conduktor)"
BUNDLE_FILE="$(mktemp)"
HTTP_RESP="$(mktemp)"
trap 'rm -f "${HTTP_RESP}" "${BUNDLE_FILE}"' EXIT

(cd "${REPO_ROOT}" && go run ./cmd/hok conduktor api/orders.openapi.yaml > "${BUNDLE_FILE}")

python3 - "${BUNDLE_FILE}" "${GW_ADMIN_URL}" "${GW_AUTH}" <<'PY'
import base64, json, sys, urllib.request, yaml

bundle_path, admin_url, auth = sys.argv[1], sys.argv[2], sys.argv[3]
auth_hdr = "Basic " + base64.b64encode(auth.encode()).decode()

with open(bundle_path, "r", encoding="utf-8") as fh:
    docs = [d for d in yaml.safe_load_all(fh) if d]

interceptors = [d for d in docs if d.get("kind") == "Interceptor"]
if len(interceptors) != 2:
    raise SystemExit(f"Expected 2 generated Interceptors from hok conduktor, got {len(interceptors)}")

for idx, ic in enumerate(interceptors, start=1):
    req = urllib.request.Request(
        f"{admin_url}/gateway/v2/interceptor",
        data=json.dumps(ic).encode("utf-8"),
        headers={"Content-Type": "application/json", "Authorization": auth_hdr},
        method="PUT",
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        raw = resp.read().decode("utf-8")
        print(f"{idx}) Installed {ic['metadata']['name']} ({ic['spec']['pluginClass']}): HTTP {resp.status}")
PY

# Step 2: Prove DataQualityPlugin blocks an invalid payload on orders.events
banner "Step 2: Verify DataQualityPlugin blocks malformed writes to orders.events"
INVALID_OUT="$(compose exec -T kafka bash -ec '
  echo "{\"invalidPayload\":true}" | /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server conduktor-gateway:6969 \
    --producer.config /tmp/admin.properties \
    --topic orders.events \
    --producer-property acks=all \
    --producer-property retries=0 2>&1 || true
')"
echo "${INVALID_OUT}" | tail -n 5
if [[ "${INVALID_OUT}" != *"ERROR"* && "${INVALID_OUT}" != *"PolicyViolation"* && "${INVALID_OUT}" != *"Record"* ]]; then
  echo "ERROR: expected Conduktor Gateway DataQualityPlugin to reject invalid orders.events payload" >&2
  exit 1
fi
echo "Verified: Conduktor Gateway blocked non-conforming write to orders.events!"

# Step 3: Send POST /orders over plain HTTP to hok-gateway (passes active schema guard!)
banner "Step 3: POST /orders over plain HTTP to hok-gateway"
TOKEN="$(cd "${REPO_ROOT}" && go run ./cmd/hok devtoken -app checkout)"

HTTP_CODE="$(curl -sS -o "${HTTP_RESP}" -w '%{http_code}' \
  -X POST "${HOK_URL}/orders" \
  -H "Host: orders" \
  -H "Authorization: Bearer ${TOKEN}" \
  -H "Idempotency-Key: demo-order-$(date +%s)-$$" \
  -H "Content-Type: application/json" \
  -d '{"customerId":"cus_alice_vip_9921","items":[{"sku":"KAFKA-BOOK","quantity":2},{"sku":"GATEWAY-PRO","quantity":1}]}')"

echo "HTTP Status: ${HTTP_CODE} Created"
cat "${HTTP_RESP}"
echo ""

if [[ "${HTTP_CODE}" != "201" ]]; then
  echo "ERROR: expected HTTP 201 from POST /orders, got ${HTTP_CODE}" >&2
  exit 1
fi

ORDER_ID="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["id"])' "${HTTP_RESP}")"
echo "Created Order ID: ${ORDER_ID}"

# Step 4: Consume orders.events through Conduktor Gateway as 'fulfillment' (read_committed)
banner "Step 4: Consume orders.events via Conduktor Gateway as 'fulfillment' (cleartext)"
FULFILLMENT_RAW="$(compose exec -T kafka bash -ec '
cat > /tmp/fulfillment.properties <<EOF
security.protocol=SASL_PLAINTEXT
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="fulfillment" password="fulfillment-secret";
EOF
/opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server conduktor-gateway:6969 \
  --consumer.config /tmp/fulfillment.properties \
  --isolation-level read_committed \
  --topic orders.events \
  --from-beginning \
  --property print.partition=true \
  --property print.offset=true \
  --property print.key=true \
  --property print.headers=true \
  --timeout-ms 8000 2>/dev/null || true
' | grep "${ORDER_ID}" | tail -n 1)"

if [[ -z "${FULFILLMENT_RAW}" ]]; then
  echo "ERROR: fulfillment consumer did not receive OrderCreated event for ${ORDER_ID}" >&2
  exit 1
fi
echo "${FULFILLMENT_RAW}"

if [[ "${FULFILLMENT_RAW}" != *'"customerId":"cus_alice_vip_9921"'* ]]; then
  echo "ERROR: expected fulfillment consumer to see cleartext customerId" >&2
  exit 1
fi

PARTITION="$(echo "${FULFILLMENT_RAW}" | sed -n 's/^Partition:\([0-9][0-9]*\).*/\1/p')"
OFFSET="$(echo "${FULFILLMENT_RAW}" | sed -n 's/.*Offset:\([0-9][0-9]*\).*/\1/p')"
echo "Verified cleartext customerId=\"cus_alice_vip_9921\" at orders.events partition=${PARTITION} offset=${OFFSET}"

# Step 5: Consume the EXACT same partition & offset through Conduktor Gateway as 'ai-agent' (read_committed)
banner "Step 5: Consume SAME orders.events partition=${PARTITION} offset=${OFFSET} as 'ai-agent' (masked)"
AI_AGENT_RAW="$(compose exec -T kafka bash -ec "
cat > /tmp/ai-agent.properties <<EOF
security.protocol=SASL_PLAINTEXT
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username=\"ai-agent\" password=\"ai-agent-secret\";
EOF
/opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server conduktor-gateway:6969 \
  --consumer.config /tmp/ai-agent.properties \
  --isolation-level read_committed \
  --topic orders.events \
  --partition ${PARTITION} \
  --offset ${OFFSET} \
  --max-messages 1 \
  --property print.partition=true \
  --property print.offset=true \
  --property print.key=true \
  --property print.headers=true \
  --timeout-ms 10000 2>/dev/null
")"

echo "${AI_AGENT_RAW}"

if [[ "${AI_AGENT_RAW}" == *"cus_alice_vip_9921"* ]]; then
  echo "ERROR: ai-agent received unmasked customerId!" >&2
  exit 1
fi
if [[ "${AI_AGENT_RAW}" != *'"customerId":"****'* ]]; then
  echo "ERROR: expected ai-agent customerId to be masked with asterisks" >&2
  exit 1
fi
if [[ "${AI_AGENT_RAW}" != *"${ORDER_ID}"* || "${AI_AGENT_RAW}" != *"KAFKA-BOOK"* ]]; then
  echo "ERROR: expected non-sensitive fields (id, items) to remain intact for ai-agent" >&2
  exit 1
fi
echo "Verified dynamic Fetch-time PII masking on orders.events[${PARTITION}@${OFFSET}]: customerId masked, id & items readable!"

# Step 6: Show declarative GitOps & Gateway manifests generated by `hok conduktor`
banner "Step 6: Declarative GitOps Catalog & Gateway Interceptors (hok conduktor)"
cat "${BUNDLE_FILE}"

printf '\nSUCCESS: Multipoint HTTP-over-Kafka + Conduktor Gateway demo completed!\n'
