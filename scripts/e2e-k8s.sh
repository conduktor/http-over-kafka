#!/usr/bin/env bash
# End-to-end Kubernetes (`kind`) integration & fault-injection test for http-over-kafka:
# - Creates an isolated kind cluster with a temporary KUBECONFIG (never touches ~/.kube/config or :8080/:19092).
# - Deploys Apache Kafka 4.4.0, upstream demo services, multi-replica Helm StatefulSet Gateways,
#   multi-replica Bridges, Deriver, Auditor, and the BridgedService Kubernetes Operator.
# - Verifies 201 mutation + Idempotency-Key replay, x-conduktor-read-model materialized GET + ETag 304,
#   forced Bridge Pod kill failover + pre-failover idempotency preservation, live BridgedService CRD
#   self-service onboarding + live HTTP routing through hok-gateway, and CR deletion route/GC cleanup.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

for cmd in kind kubectl helm docker go curl python3; do
  if ! command -v "$cmd" >/dev/null 2>&1; then
    echo "e2e-k8s: missing required command '$cmd'" >&2
    exit 1
  fi
done

CLUSTER_NAME="hok-e2e-$$"
TMP_DIR="$(mktemp -d)"
export KUBECONFIG="${TMP_DIR}/kubeconfig"
NS="hok-e2e"
PF_PID=""

IMAGES=()

cleanup() {
  local rc=$?
  if [[ "$rc" -ne 0 ]]; then
    echo "=== E2E FAILURE DIAGNOSTICS ===" >&2
    kubectl -n "$NS" get pods -o wide >&2 || true
    kubectl -n "$NS" logs -l app.kubernetes.io/part-of=http-over-kafka --tail=40 --prefix=true >&2 || true
  fi
  if [[ -n "$PF_PID" ]] && kill -0 "$PF_PID" >/dev/null 2>&1; then
    kill "$PF_PID" >/dev/null 2>&1 || true
  fi
  kind delete cluster --name "$CLUSTER_NAME" >/dev/null 2>&1 || true
  if [[ "${#IMAGES[@]}" -gt 0 ]]; then
    docker rmi "${IMAGES[@]}" >/dev/null 2>&1 || true
  fi
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT INT TERM

echo "==> [1/6] Creating isolated kind cluster ${CLUSTER_NAME}..."
cat > "${TMP_DIR}/kind-config.yaml" <<'YAML'
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
  - role: control-plane
    kubeadmConfigPatches:
      - |
        kind: KubeletConfiguration
        syncFrequency: 5s
YAML
kind create cluster --name "$CLUSTER_NAME" --config "${TMP_DIR}/kind-config.yaml" --kubeconfig "$KUBECONFIG" --wait 90s >/dev/null

echo "==> [2/6] Compiling static Linux binaries and loading container images into kind..."
docker_arch="$(docker info --format '{{.Architecture}}')"
case "$docker_arch" in
  x86_64|amd64)  target_arch="amd64" ;;
  aarch64|arm64) target_arch="arm64" ;;
  *) echo "e2e-k8s: unsupported docker architecture '$docker_arch'" >&2; exit 1 ;;
esac

mkdir -p "${TMP_DIR}/img"
cat > "${TMP_DIR}/img/Dockerfile" <<'DOCKER'
FROM gcr.io/distroless/static-debian12:nonroot
ARG BIN
COPY --chmod=0555 ${BIN} /app
USER 65532:65532
ENTRYPOINT ["/app"]
DOCKER

for comp in gateway bridge deriver audit operator orders payments; do
  CGO_ENABLED=0 GOOS=linux GOARCH="$target_arch" \
    go build -trimpath -buildvcs=false -ldflags="-s -w -buildid=" \
    -o "${TMP_DIR}/img/${comp}" "./cmd/${comp}"
  img="hok-local/${comp}:e2e"
  docker build -q --build-arg "BIN=${comp}" -t "$img" "${TMP_DIR}/img" >/dev/null
  IMAGES+=("$img")
done
# Load locally built single-arch images; let kind's containerd pull multi-arch apache/kafka:4.4.0 directly
# (avoids Docker Desktop multi-platform manifest digest errors in `kind load`).
kind load docker-image "${IMAGES[@]}" --name "$CLUSTER_NAME" >/dev/null

echo "==> [3/6] Deploying in-cluster Kafka 4.4.0 and upstream HTTP services..."
kubectl create namespace "$NS" >/dev/null

kubectl -n "$NS" apply -f - >/dev/null <<'YAML'
apiVersion: apps/v1
kind: Deployment
metadata:
  name: kafka
spec:
  replicas: 1
  selector:
    matchLabels:
      app: kafka
  template:
    metadata:
      labels:
        app: kafka
    spec:
      containers:
        - name: kafka
          image: apache/kafka:4.4.0
          imagePullPolicy: IfNotPresent
          ports:
            - containerPort: 9092
          env:
            - name: KAFKA_NODE_ID
              value: "1"
            - name: KAFKA_PROCESS_ROLES
              value: "broker,controller"
            - name: KAFKA_LISTENERS
              value: "PLAINTEXT://:9092,CONTROLLER://:9093"
            - name: KAFKA_ADVERTISED_LISTENERS
              value: "PLAINTEXT://kafka:9092"
            - name: KAFKA_CONTROLLER_LISTENER_NAMES
              value: "CONTROLLER"
            - name: KAFKA_LISTENER_SECURITY_PROTOCOL_MAP
              value: "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT"
            - name: KAFKA_CONTROLLER_QUORUM_VOTERS
              value: "1@localhost:9093"
            - name: KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR
              value: "1"
            - name: KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR
              value: "1"
            - name: KAFKA_TRANSACTION_STATE_LOG_MIN_ISR
              value: "1"
            - name: KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS
              value: "0"
          readinessProbe:
            tcpSocket:
              port: 9092
            initialDelaySeconds: 4
            periodSeconds: 3
---
apiVersion: v1
kind: Service
metadata:
  name: kafka
spec:
  selector:
    app: kafka
  ports:
    - port: 9092
      targetPort: 9092
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: orders
spec:
  replicas: 1
  selector:
    matchLabels:
      app: orders
  template:
    metadata:
      labels:
        app: orders
    spec:
      containers:
        - name: orders
          image: hok-local/orders:e2e
          imagePullPolicy: Never
          env:
            - name: ADDR
              value: ":8081"
          ports:
            - containerPort: 8081
          readinessProbe:
            tcpSocket:
              port: 8081
            initialDelaySeconds: 1
            periodSeconds: 2
---
apiVersion: v1
kind: Service
metadata:
  name: orders
spec:
  selector:
    app: orders
  ports:
    - port: 8081
      targetPort: 8081
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: payments
spec:
  replicas: 1
  selector:
    matchLabels:
      app: payments
  template:
    metadata:
      labels:
        app: payments
    spec:
      containers:
        - name: payments
          image: hok-local/payments:e2e
          imagePullPolicy: Never
          env:
            - name: ADDR
              value: ":8082"
          ports:
            - containerPort: 8082
          readinessProbe:
            tcpSocket:
              port: 8082
            initialDelaySeconds: 1
            periodSeconds: 2
---
apiVersion: v1
kind: Service
metadata:
  name: payments
spec:
  selector:
    app: payments
  ports:
    - port: 8082
      targetPort: 8082
YAML

kubectl -n "$NS" rollout status deploy/kafka deploy/orders deploy/payments --timeout=120s >/dev/null

echo "==> [4/6] Provisioning role-separated Ed25519 Secrets & deploying multi-instance Helm release..."
gw_keys="$(go run ./cmd/hok keygen -role gateway -kid gw-e2e-1)"
br_keys="$(go run ./cmd/hok keygen -role bridge -kid br-e2e-1)"
gw_priv="$(printf '%s\n' "$gw_keys" | awk -F= '/^HOK_GATEWAY_SIGNING_KEY=/ {sub(/^[^=]+=/, ""); print}')"
gw_pub="$(printf '%s\n' "$gw_keys" | awk -F= '/^HOK_TRUSTED_GATEWAY_KEYS=/ {sub(/^[^=]+=/, ""); print}')"
br_priv="$(printf '%s\n' "$br_keys" | awk -F= '/^HOK_BRIDGE_SIGNING_KEY=/ {sub(/^[^=]+=/, ""); print}')"
br_pub="$(printf '%s\n' "$br_keys" | awk -F= '/^HOK_TRUSTED_BRIDGE_KEYS=/ {sub(/^[^=]+=/, ""); print}')"

kubectl -n "$NS" create secret generic hok-gateway-signing \
  --from-literal="HOK_GATEWAY_SIGNING_KEY=${gw_priv}" >/dev/null
kubectl -n "$NS" create secret generic hok-bridge-signing \
  --from-literal="HOK_BRIDGE_SIGNING_KEY=${br_priv}" >/dev/null
kubectl -n "$NS" create secret generic hok-trusted-keys \
  --from-literal="HOK_TRUSTED_GATEWAY_KEYS=${gw_pub}" \
  --from-literal="HOK_TRUSTED_BRIDGE_KEYS=${br_pub}" >/dev/null

cat > "${TMP_DIR}/values-e2e.yaml" <<'YAML'
fullnameOverride: "hok"
specWatchInterval: "1s"
image:
  repositoryPrefix: "hok-local"
  separator: "/"
  pullPolicy: "Never"
  tag: "e2e"
kafka:
  brokers: "kafka:9092"
  partitions: 4
identity:
  trustedKeys:
    existingSecret: "hok-trusted-keys"
gateway:
  replicas: 2
  auth:
    mode: "trusted-header"
    trustedHeader: "X-Authenticated-Caller"
    trustedInstanceHeader: "X-Authenticated-Instance"
bridgeDefaults:
  stateDir: "/var/lib/hok/state"
  stateSizeLimit: "256Mi"
audit:
  enabled: true
operator:
  enabled: true
  clusterScoped: true
  reconcileInterval: "1s"
specsConfigMap:
  files:
    orders.openapi.yaml: |
      openapi: 3.0.3
      info:
        title: Orders Service
        version: "1.0"
      paths:
        /orders:
          post:
            operationId: createOrder
            x-conduktor-event:
              on: 201
              topic: orders.events
              type: OrderCreated
              key: $.response.body.id
              value:
                id: $.response.body.id
                customerId: $.request.body.customerId
                items: $.request.body.items
            responses:
              "201":
                description: Created
        /orders/{orderId}:
          get:
            operationId: getOrder
            x-conduktor-read-model:
              topic: orders.events
              keyFrom: $.request.pathParams.orderId
              onMiss: passthrough
            parameters:
              - name: orderId
                in: path
                required: true
                schema:
                  type: string
            responses:
              "200":
                description: OK
    payments.openapi.yaml: |
      openapi: 3.0.3
      info:
        title: Payments Service
        version: "1.0"
      paths:
        /charges:
          post:
            operationId: createCharge
            responses:
              "201":
                description: Charged
YAML

helm upgrade --install hok ./charts/http-over-kafka \
  --namespace "$NS" \
  -f "${TMP_DIR}/values-e2e.yaml" \
  --wait --timeout 150s >/dev/null

kubectl -n "$NS" rollout status statefulset/hok-gateway deploy/hok-bridge-orders deploy/hok-deriver-orders deploy/hok-bridge-payments deploy/hok-audit deploy/hok-operator --timeout=120s >/dev/null

# Let kubectl bind an ephemeral 127.0.0.1 port directly (zero TOCTOU port-allocation race).
PF_LOG="${TMP_DIR}/pf.log"
kubectl -n "$NS" port-forward svc/hok-gateway :8080 >"$PF_LOG" 2>&1 &
PF_PID=$!

LOCAL_PORT=""
for _ in $(seq 1 40); do
  if ! kill -0 "$PF_PID" >/dev/null 2>&1; then
    echo "e2e-k8s: kubectl port-forward exited unexpectedly:" >&2
    cat "$PF_LOG" >&2
    exit 1
  fi
  LOCAL_PORT="$(sed -n 's/.*Forwarding from 127\.0\.0\.1:\([0-9][0-9]*\).*/\1/p' "$PF_LOG" | head -n 1)"
  if [[ -n "$LOCAL_PORT" ]]; then
    break
  fi
  sleep 0.25
done
if [[ -z "$LOCAL_PORT" ]]; then
  echo "e2e-k8s: timed out waiting for port-forward local port:" >&2
  cat "$PF_LOG" >&2
  exit 1
fi

probe_ready=0
for _ in $(seq 1 40); do
  if ! kill -0 "$PF_PID" >/dev/null 2>&1; then
    echo "e2e-k8s: port-forward died during gateway readiness check" >&2
    cat "$PF_LOG" >&2
    exit 1
  fi
  pcode="$(curl -s --max-time 5 -o /dev/null -w '%{http_code}' "http://127.0.0.1:${LOCAL_PORT}/orders/probe" \
    -H "Host: orders" -H "X-Authenticated-Caller: e2e-suite" || true)"
  if [[ "$pcode" == "200" || "$pcode" == "404" ]]; then
    probe_ready=1
    break
  fi
  sleep 0.5
done
if [[ "$probe_ready" != "1" ]]; then
  echo "e2e-k8s: gateway port-forward did not become reachable" >&2
  exit 1
fi

echo "==> [5/6] Verifying sync mutation, Idempotency-Key replay, read-model ETag 304, and Bridge pod kill failover..."
resp_hdr="${TMP_DIR}/create.hdr"
resp_body="${TMP_DIR}/create.json"
code="$(curl -sS --max-time 10 -D "$resp_hdr" -o "$resp_body" -w '%{http_code}' \
  -X POST "http://127.0.0.1:${LOCAL_PORT}/orders" \
  -H "Host: orders" \
  -H "X-Authenticated-Caller: checkout" \
  -H "X-Authenticated-Instance: checkout-1" \
  -H "Idempotency-Key: k8s-idem-001" \
  -H "Content-Type: application/json" \
  --data '{"customerId":"cust-k8s","items":[{"sku":"SKU-1","quantity":2}]}')"

if [[ "$code" != "201" ]]; then
  echo "e2e-k8s: expected 201 on POST /orders, got ${code}: $(cat "$resp_body")" >&2
  exit 1
fi
order_id="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["id"])' "$resp_body")"

# Replay same Idempotency-Key -> must return 201 + Idempotent-Replayed: true.
replay_hdr="${TMP_DIR}/replay.hdr"
code="$(curl -sS --max-time 10 -D "$replay_hdr" -o /dev/null -w '%{http_code}' \
  -X POST "http://127.0.0.1:${LOCAL_PORT}/orders" \
  -H "Host: orders" \
  -H "X-Authenticated-Caller: checkout" \
  -H "X-Authenticated-Instance: checkout-1" \
  -H "Idempotency-Key: k8s-idem-001" \
  -H "Content-Type: application/json" \
  --data '{"customerId":"cust-k8s","items":[{"sku":"SKU-1","quantity":2}]}')"
if [[ "$code" != "201" ]] || ! grep -qi '^Idempotent-Replayed: true' "$replay_hdr"; then
  echo "e2e-k8s: expected Idempotent-Replayed: true on retry, got code=${code}" >&2
  cat "$replay_hdr" >&2
  exit 1
fi

# Wait for Deriver -> orders.events -> Gateway x-conduktor-read-model projection + verify ETag 304.
proj_hdr="${TMP_DIR}/proj.hdr"
etag=""
for _ in $(seq 1 40); do
  curl -sS --max-time 10 -D "$proj_hdr" -o /dev/null \
    "http://127.0.0.1:${LOCAL_PORT}/orders/${order_id}" \
    -H "Host: orders" \
    -H "X-Authenticated-Caller: checkout"
  if grep -qi '^X-Projection-Topic: orders.events' "$proj_hdr"; then
    etag="$(awk 'tolower($1) == "etag:" {gsub(/\r/, "", $2); print $2}' "$proj_hdr")"
    break
  fi
  sleep 0.25
done
if [[ -z "$etag" ]]; then
  echo "e2e-k8s: materialized GET projection did not converge for ${order_id}" >&2
  cat "$proj_hdr" >&2
  exit 1
fi

code304="$(curl -sS --max-time 10 -o /dev/null -w '%{http_code}' \
  "http://127.0.0.1:${LOCAL_PORT}/orders/${order_id}" \
  -H "Host: orders" \
  -H "X-Authenticated-Caller: checkout" \
  -H "If-None-Match: ${etag}")"
if [[ "$code304" != "304" ]]; then
  echo "e2e-k8s: expected 304 Not Modified on If-None-Match ${etag}, got ${code304}" >&2
  exit 1
fi

# Force-kill one active bridge-orders pod and verify surviving replica serves new mutations & preserves pre-kill idempotency.
victim_pod="$(kubectl -n "$NS" get pods -l app.kubernetes.io/component=bridge,hok.conduktor.io/service=orders -o jsonpath='{.items[0].metadata.name}')"
if [[ -z "$victim_pod" ]]; then
  echo "e2e-k8s: no bridge-orders pod found to terminate" >&2
  exit 1
fi
kubectl -n "$NS" delete pod "$victim_pod" --grace-period=0 --force >/dev/null

failover_ok=0
for _ in $(seq 1 30); do
  c="$(curl -sS --max-time 10 -o /dev/null -w '%{http_code}' \
    -X POST "http://127.0.0.1:${LOCAL_PORT}/orders" \
    -H "Host: orders" \
    -H "X-Authenticated-Caller: checkout" \
    -H "Idempotency-Key: k8s-idem-after-kill" \
    -H "Content-Type: application/json" \
    --data '{"customerId":"cust-after-kill","items":[{"sku":"SKU-2","quantity":1}]}' || true)"
  if [[ "$c" == "201" ]]; then
    failover_ok=1
    break
  fi
  sleep 1
done
if [[ "$failover_ok" != "1" ]]; then
  echo "e2e-k8s: post-failover mutation did not succeed with 201" >&2
  exit 1
fi

# Verify original Idempotency-Key k8s-idem-001 still replays the exact original order_id after pod failover!
post_kill_hdr="${TMP_DIR}/post_kill_replay.hdr"
post_kill_body="${TMP_DIR}/post_kill_replay.json"
pk_code="$(curl -sS --max-time 10 -D "$post_kill_hdr" -o "$post_kill_body" -w '%{http_code}' \
  -X POST "http://127.0.0.1:${LOCAL_PORT}/orders" \
  -H "Host: orders" \
  -H "X-Authenticated-Caller: checkout" \
  -H "X-Authenticated-Instance: checkout-1" \
  -H "Idempotency-Key: k8s-idem-001" \
  -H "Content-Type: application/json" \
  --data '{"customerId":"cust-k8s","items":[{"sku":"SKU-1","quantity":2}]}')"
pk_id="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["id"])' "$post_kill_body")"
if [[ "$pk_code" != "201" ]] || [[ "$pk_id" != "$order_id" ]] || ! grep -qi '^Idempotent-Replayed: true' "$post_kill_hdr"; then
  echo "e2e-k8s: post-failover idempotency replay mismatch (code=${pk_code} id=${pk_id} want=${order_id})" >&2
  cat "$post_kill_hdr" >&2
  exit 1
fi

echo "==> [6/6] Verifying live multi-namespace BridgedService self-service routing & removal via hok-operator..."
TEAM_NS="hok-team-warehouse"
kubectl create namespace "$TEAM_NS" >/dev/null

kubectl -n "$TEAM_NS" apply -f - >/dev/null <<'YAML'
apiVersion: apps/v1
kind: Deployment
metadata:
  name: warehouse
spec:
  replicas: 1
  selector:
    matchLabels:
      app: warehouse
  template:
    metadata:
      labels:
        app: warehouse
    spec:
      containers:
        - name: warehouse
          image: hok-local/orders:e2e
          imagePullPolicy: Never
          env:
            - name: ADDR
              value: ":8081"
          ports:
            - containerPort: 8081
          readinessProbe:
            tcpSocket:
              port: 8081
            initialDelaySeconds: 1
            periodSeconds: 2
---
apiVersion: v1
kind: Service
metadata:
  name: warehouse
spec:
  selector:
    app: warehouse
  ports:
    - port: 8081
      targetPort: 8081
---
apiVersion: hok.conduktor.io/v1alpha1
kind: BridgedService
metadata:
  name: inventory
spec:
  # Unqualified cross-namespace Service URL -> automatically qualified by hok-operator
  # to http://warehouse.hok-team-warehouse.svc:8081!
  upstream: "http://warehouse:8081"
  bridge:
    replicas: 1
  openapiSpec: |
    openapi: 3.0.3
    info:
      title: Inventory API
      version: "1.0"
    paths:
      /orders:
        post:
          operationId: reserveInventoryOrder
          responses:
            "201":
              description: Reserved
---
apiVersion: hok.conduktor.io/v1alpha1
kind: BridgedService
metadata:
  name: malformed
spec:
  upstream: "http://warehouse:8081"
  openapiSpec: "invalid: [[["
YAML

kubectl -n "$TEAM_NS" rollout status deploy/warehouse --timeout=90s >/dev/null

inv_phase=""
bad_phase=""
for _ in $(seq 1 30); do
  inv_phase="$(kubectl -n "$TEAM_NS" get bridgedservice inventory -o jsonpath='{.status.phase}' 2>/dev/null || true)"
  bad_phase="$(kubectl -n "$TEAM_NS" get bridgedservice malformed -o jsonpath='{.status.phase}' 2>/dev/null || true)"
  if [[ "$inv_phase" == "Ready" && "$bad_phase" == "InvalidContract" ]]; then
    break
  fi
  sleep 1
done

if [[ "$inv_phase" != "Ready" || "$bad_phase" != "InvalidContract" ]]; then
  echo "e2e-k8s: BridgedService status mismatch (inventory=${inv_phase}, malformed=${bad_phase})" >&2
  kubectl -n "$TEAM_NS" get bridgedservices -o yaml >&2
  exit 1
fi

kubectl -n "$NS" rollout status deploy/hok-bridge-inventory --timeout=90s >/dev/null

# Send a real HTTP mutation through hok-gateway to the dynamically onboarded cross-namespace "inventory" BridgedService!
inv_routed=0
for _ in $(seq 1 90); do
  icode="$(curl -s --max-time 10 -o "${TMP_DIR}/inv.json" -w '%{http_code}' \
    -X POST "http://127.0.0.1:${LOCAL_PORT}/orders" \
    -H "Host: inventory" \
    -H "X-Authenticated-Caller: warehouse" \
    -H "Idempotency-Key: inv-idem-001" \
    -H "Content-Type: application/json" \
    --data '{"customerId":"cust-inv","items":[{"sku":"SKU-9","quantity":3}]}' || true)"
  if [[ "$icode" == "201" ]]; then
    inv_routed=1
    break
  fi
  sleep 1
done
if [[ "$inv_routed" != "1" ]]; then
  echo "e2e-k8s: dynamic BridgedService 'inventory' did not route 201 through hok-gateway (last body: $(cat "${TMP_DIR}/inv.json" 2>/dev/null || true))" >&2
  exit 1
fi

# Delete BridgedService 'inventory' in TEAM_NS and verify dynamic Gateway route drops to 404 & hok-bridge-inventory in NS is GC'd.
kubectl -n "$TEAM_NS" delete bridgedservice inventory --wait=true >/dev/null

inv_removed=0
for _ in $(seq 1 90); do
  dcode="$(curl -s --max-time 5 -o /dev/null -w '%{http_code}' \
    -X POST "http://127.0.0.1:${LOCAL_PORT}/orders" \
    -H "Host: inventory" \
    -H "X-Authenticated-Caller: warehouse" \
    -H "Content-Type: application/json" \
    --data '{"customerId":"cust-inv","items":[{"sku":"SKU-9","quantity":1}]}' || true)"
  if [[ "$dcode" == "404" ]] && ! kubectl -n "$NS" get deploy hok-bridge-inventory >/dev/null 2>&1; then
    inv_removed=1
    break
  fi
  sleep 1
done
if [[ "$inv_removed" != "1" ]]; then
  echo "e2e-k8s: deleted BridgedService 'inventory' did not clean up gateway route or bridge deployment" >&2
  exit 1
fi

echo "✔ Kubernetes kind E2E suite passed (StatefulSet Gateways, Bridge failover + replay, Read-Model 304, live BridgedService E2E routing & GC)!"
