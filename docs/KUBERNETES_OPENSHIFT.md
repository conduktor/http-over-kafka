# Kubernetes & Red Hat OpenShift Production Deployment Guide

This guide covers production deployment topologies, security hardening, GitOps automation, and Day-2 operations for **`http-over-kafka`** across vanilla Kubernetes (**EKS, GKE, AKS, on-prem**) and **Red Hat OpenShift 4.x** (with **Red Hat AMQ Streams / Strimzi**, **OpenShift Service Mesh / Istio**, and **Conduktor**).

---

## 1. Three Production Deployment Topologies

`http-over-kafka` decouples ingress HTTP termination (`gateway`), transactional upstream execution (`bridge`), CloudEvent projection (`deriver`), and forensic verification (`audit`) so platform teams can pick the exact blast-radius isolation required per service.

### Topology A — Multi-Instance Cluster Data Plane (Recommended Default)

```text
Ingress / OpenShift Route / Gateway API HTTPRoute
  (Host: orders.apps.example.com -> service "orders")
                      │
                      ▼
     ┌─────────────────────────────────┐
     │  StatefulSet: hok-gateway-0..N  │  ◀── HPA + PDB + ServiceMonitor
     │  owns http.responses.<pod-name> │      x-conduktor-read-model RAM views
     └────────────────┬────────────────┘
                      │ mTLS / SASL / OIDC
                      ▼
     ┌─────────────────────────────────┐
     │   Apache Kafka / AMQ Streams    │  ◀── RF=3, min.insync.replicas=2
     │   + Conduktor Gateway Protect   │      hok strimzi + hok conduktor GitOps
     └───────┬─────────────────┬───────┘
             │                 │
             ▼                 ▼
┌─────────────────────────┐  ┌──────────────────────────┐
│ Deployment: bridge-svc  │  │ Deployment: deriver-svc  │
│ 2..P pods (KEDA on lag) │  │ Recreate + TX ID fencing │
│ emptyDir HOK_STATE_DIR  │  │ emits binary CloudEvents │
└────────────┬────────────┘  └──────────────────────────┘
             │ Plain HTTP
             ▼
  Unmodified Service Pods
```

- **Why `StatefulSet` for `gateway` (`SPEC D11`)?** Every Gateway replica gets a deterministic ordinal pod identity (`<fullname>-gateway-0`, `<fullname>-gateway-1`, ...) and consumes its dedicated 1-partition reply topic (`http.responses.<pod>`). Rolling updates and HPA scale-events never trigger consumer-group rebalance pauses on in-flight HTTP calls and never leak orphan reply topics. *(Keep Helm release names concise — or set `fullnameOverride: hok` — so `<fullname>-gateway-<maxOrdinal>` fits within the 48-character wire identifier limit `^[a-z][a-z0-9-]{0,47}$`.)*
- **Why `Deployment` + KEDA + `emptyDir` for `bridge`?** Bridge replicas form consumer group `hok-bridge.<service>` across `http.requests.<service>` partitions, using one transactional producer (`hok-bridge.<service>.<partition>`) per assigned partition. Because `http.bridge-state.<service>` in Kafka is the authoritative compacted source of truth, mount node-local `emptyDir` (`stateDir` + `stateSizeLimit`) on multi-replica Bridges for fast disk-offloaded 24h response storage without cross-node `ReadWriteOnce` PVC conflicts.
- **Why `Recreate` strategy for `deriver`?** `deriver-<service>` uses a stable `HOK_DERIVER_INSTANCE` (`hok-deriver.<service>.<instance>`) so a restarted pod immediately fences any zombie transaction before emitting CloudEvents.

---

### Topology B — Zero-Trust Localhost Sidecar Bridge (`127.0.0.1`)

For high-sensitivity services (e.g., `payments`, core ledger) where mutation endpoints should never be exposed on the Kubernetes pod network:

1. Run the `bridge` container as a **sidecar inside the upstream microservice's own Pod** with `HOK_UPSTREAM=http://127.0.0.1:8082`.
2. Bind the microservice's HTTP server to `127.0.0.1:8082` (or lock down pod ingress with `NetworkPolicy`).
3. In the central `http-over-kafka` Helm release, register the service on `gateway` and set `bridge.enabled: false`:

```yaml
services:
  - name: payments
    # Leave upstream empty ("") if all mutations use sync/async and reads are projected;
    # set an internal ClusterIP URL only if direct passthrough GETs are used.
    upstream: ""
    bridge:
      enabled: false # Bridge runs as a localhost sidecar inside the payments Pod
    deriver:
      enabled: false # Enable when payments.openapi.yaml declares x-conduktor-event mappings
```

---

### Topology C — Cross-Zone DMZ-to-Private-VPC Bridge

Deploy `gateway` alone in your edge/DMZ cluster (`services[*].bridge.enabled: false`, `services[*].deriver.enabled: false`), and deploy `bridge` + `deriver` inside a locked-down private cluster (`gateway.replicas: 0`). All communication from the private zone is **outbound-only** to Kafka (`9093/tcp` mTLS); zero inbound firewall ports are opened into the private VPC.

---

## 2. Installing with the Official OCI Helm Chart

### Step 1 — Provision Role-Separated Ed25519 Keys (`SPEC D10` & `D17`)

Generate separate signing keys for `gateway` and `bridge` so a compromised Gateway pod can never forge Bridge execution outcomes:

```bash
hok keygen -role gateway -kid gw-prod-1
hok keygen -role bridge  -kid br-prod-1

kubectl create namespace hok

kubectl -n hok create secret generic hok-gateway-signing \
  --from-literal=HOK_GATEWAY_SIGNING_KEY="gw-prod-1:<base64-32B-seed>"

kubectl -n hok create secret generic hok-bridge-signing \
  --from-literal=HOK_BRIDGE_SIGNING_KEY="br-prod-1:<base64-32B-seed>"

kubectl -n hok create secret generic hok-trusted-keys \
  --from-literal=HOK_TRUSTED_GATEWAY_KEYS="gw-prod-1:<base64-32B-pub>" \
  --from-literal=HOK_TRUSTED_BRIDGE_KEYS="br-prod-1:<base64-32B-pub>"
```

### Step 2 — Install & Initial Traffic Cutover (`SPEC D14` & `D15`)

> **Initial Traffic Ordering (`SPEC D14` & `D15`):**
> - **Auto-provisioned Kafka clusters (no Strimzi pre-created topics):** Install with `gateway.replicas=3` and `--wait` *before* attaching external ingress (`HTTPRoute` / `Route` / `Ingress`). `gateway` creates `http.requests.<svc>` (`D15`) while `bridge` establishes `#genesis` at offset `0` (`D14`) in a single atomic Helm rollout.
> - **Pre-provisioned GitOps clusters (`hok strimzi` / `hok conduktor`) where external ingress already points to `hok-gateway`:** Because `http.requests.<svc>` already exists, install with `gateway.replicas=0` first, wait for `bridge` rollout to record `#genesis`, and then scale `gateway.replicas=3` so zero early commands arrive before genesis memory exists.

```bash
helm upgrade --install hok oci://ghcr.io/conduktor/charts/http-over-kafka \
  --version 0.5.0 \
  --namespace hok \
  --wait \
  --set fullnameOverride="hok" \
  --set kafka.brokers="amq-streams-kafka-bootstrap.kafka.svc:9092" \
  --set identity.trustedKeys.existingSecret="hok-trusted-keys" \
  --set gateway.jwt.issuer="https://idp.example.com" \
  --set gateway.jwt.audience="http-over-kafka" \
  --set gateway.jwt.jwksUrl="https://idp.example.com/.well-known/jwks.json" \
  --set gateway.replicas=3 \
  --set bridgeDefaults.stateDir="/var/lib/hok/state" \
  --set bridgeDefaults.stateSizeLimit="4Gi" \
  --set bridgeDefaults.keda.enabled=true \
  --set serviceMonitor.enabled=true \
  --set networkPolicy.enabled=true
```

---

## 3. Red Hat OpenShift 4.x, UBI 9 Micro & FIPS 140-3

Enterprise OpenShift clusters enforce `restricted-v2` SecurityContextConstraints, Red Hat Universal Base Images (UBI), and — in regulated sectors — **FIPS 140-3** cryptography.

### 3.1 Zero-Friction `restricted-v2` SCC + First-Class Strimzi mTLS Mounts

1. Create the OpenShift project and Ed25519 Secrets (`hok-gateway-signing`, `hok-bridge-signing`, `hok-trusted-keys`) in `hok-prod` as shown in Section 2.
2. Ensure your Strimzi / AMQ Streams cluster CA Secret (`amq-streams-cluster-ca-cert`) and per-component `KafkaUser` TLS Secrets (`hok-gateway`, `hok-bridge-orders`, `hok-deriver-orders`, `hok-bridge-payments`, `hok-audit`) exist in `hok-prod` (either deployed in the same namespace or synced from `kafka` via External Secrets / Reflector).
3. Notice how `gateway` resolves target services by the **first DNS label of `Host`** (`orders.apps.ocp-prod.example.com` routes to service `orders`; `payments.apps.ocp-prod.example.com` routes to `payments`).

`values-openshift.yaml`:

```yaml
fullnameOverride: "hok"

openshift:
  # Omits fixed runAsUser / runAsGroup / fsGroup from Pod and container specs so
  # OpenShift restricted-v2 injects the namespace UID range + GID 0 cleanly.
  enabled: true

image:
  repositoryPrefix: ghcr.io/conduktor/http-over-kafka
  separator: "/"
  tag: "0.5.0-ubi9"

kafka:
  brokers: "amq-streams-kafka-bootstrap.kafka.svc:9093"
  # First-class mTLS mounts: mounts cluster CA into every pod and per-role KafkaUser Secrets below
  tls:
    enabled: true
    caSecretName: "amq-streams-cluster-ca-cert"
    caCertKey: "ca.crt"
  extraEnv:
    # Enable Go 1.27's native FIPS 140-3 cryptographic module (SHA-256, TLS 1.3, Ed25519 FIPS 186-5)
    - name: GODEBUG
      value: "fips140=on"

identity:
  gatewaySigning:
    existingSecret: "hok-gateway-signing"
    secretKey: "HOK_GATEWAY_SIGNING_KEY"
  bridgeSigning:
    existingSecret: "hok-bridge-signing"
    secretKey: "HOK_BRIDGE_SIGNING_KEY"
  trustedKeys:
    existingSecret: "hok-trusted-keys"

gateway:
  replicas: 3
  kafkaClientSecretName: "hok-gateway"
  jwt:
    issuer: "https://sso.example.com/realms/prod"
    audience: "http-over-kafka"
    jwksUrl: "https://sso.example.com/realms/prod/protocol/openid-connect/certs"
  # Expose service "orders" via native OpenShift edge-TLS Route (Host starts with "orders.")
  openshiftRoute:
    enabled: true
    host: "orders.apps.ocp-prod.example.com"
    tls:
      enabled: true
      termination: edge
      insecureEdgeTerminationPolicy: Redirect

services:
  - name: orders
    upstream: "http://orders.commerce.svc:8081"
    bridge:
      replicas: 2
      kafkaClientSecretName: "hok-bridge-orders"
      stateDir: "/var/lib/hok/state"
      stateSizeLimit: "2Gi"
    deriver:
      enabled: true
      kafkaClientSecretName: "hok-deriver-orders"
  - name: payments
    upstream: "http://payments.commerce.svc:8082"
    bridge:
      replicas: 2
      kafkaClientSecretName: "hok-bridge-payments"
      stateDir: "/var/lib/hok/state"
      stateSizeLimit: "2Gi"
    deriver:
      enabled: false

audit:
  enabled: true
  kafkaClientSecretName: "hok-audit"

serviceMonitor:
  enabled: true

networkPolicy:
  enabled: true
```

> **OpenShift Developer Catalog Visual UI:** [`charts/http-over-kafka/values.schema.json`](../charts/http-over-kafka/values.schema.json) provides typed Draft-07 validation and automatically renders a visual form UI in the OpenShift Console Helm Catalog.

### 3.2 Building Images with Compile-Time Default FIPS 140-3 (`GOFIPS140`)

Passing `--build-arg GOFIPS140=v1.0.0` to [`Dockerfile.ubi`](../Dockerfile.ubi) embeds Go's validated FIPS 140-3 cryptographic module and enables FIPS 140-3 mode by default at startup without needing `GODEBUG=fips140=on` (ensure cluster manifests do not set `GODEBUG=fips140=off`):

```bash
for cmd in gateway bridge deriver audit operator hok; do
  docker build -f Dockerfile.ubi \
    --build-arg CMD="$cmd" \
    --build-arg GOFIPS140=v1.0.0 \
    -t "quay.io/my-org/http-over-kafka/${cmd}:0.5.0-ubi9-fips" .
done
```

---

## 4. Strimzi / Red Hat AMQ Streams & Conduktor GitOps (`hok strimzi` + `hok conduktor`)

On production Strimzi / Red Hat AMQ Streams clusters, `auto.create.topics.enable` is disabled and `simple` ACL authorization is enforced.

### 4.1 Generate `KafkaTopic` & Least-Privilege `KafkaUser` CRDs

By default, `hok strimzi` emits **`kafka.strimzi.io/v1`** (Strimzi 1.0+ / AMQ Streams 3.x). Pass **`-api-version v1beta2`** when targeting older AMQ Streams 2.x / Strimzi 0.4x clusters:

```bash
hok strimzi \
  -api-version v1 \
  -cluster amq-streams \
  -namespace kafka \
  -partitions 6 \
  -replication-factor 3 \
  -auth tls \
  -strict-observe-acl \
  -strict-reply-acl \
  -gateway-prefix hok-gateway \
  -gateway-replicas 3 \
  -out gitops/strimzi-resources.yaml \
  orders=api/orders.openapi.yaml \
  payments=api/payments.openapi.yaml
```

*(Note: For single-broker development clusters only, `-replication-factor 1` is permitted; for any multi-broker cluster `RF >= 2`, `hok strimzi` automatically configures `min.insync.replicas: "2"` and `unclean.leader.election.enable: "false"` as enforced by `bridge.checkStateConfig`.)*

What `hok strimzi` guarantees:
1. **D14 Durability Invariants:** `http.bridge-state.<svc>` and `http.bridge-layout.<svc>` use pure `cleanup.policy: compact` without `retention.ms`/`retention.bytes`, matching `bridge.checkStateConfig`. `http.event-dedup.<svc>` retention automatically tracks `-dedup-window` (`HOK_DEDUP_WINDOW` + 24h).
2. **Stable Collision-Proof Kubernetes Names:** Valid `<=63`-char DNS-1123 topic and user names are preserved verbatim (so adding new topics never shifts existing CR names), with deterministic SHA-256 suffixes when normalization or truncation occurs. External topics referenced by `x-conduktor-read-model` receive `Read` ACLs on `hok-gateway` while leaving topic lifecycle owned by their producing application.
3. **Zero `CreateTopics` Privilege Required:** Runtime binaries inspect `ListTopics` (`Describe`) first and never issue `CreateTopics` when topics already exist. Passing `-strict-reply-acl` with `-gateway-replicas` pre-provisions every `http.responses.<prefix>-<ordinal>` topic (set `-gateway-replicas` to `gateway.autoscaling.maxReplicas` when HPA is enabled) and removes `Create` ACLs entirely.

| Generated `KafkaUser` | Allowed Kafka Operations (Least-Privilege) |
|---|---|
| `hok-gateway` | `Write`/`Describe` `http.requests.<svc>`, `Read`/`Write`/`Describe` `http.async-status`, `Read`/`Describe` pre-provisioned `http.responses.<pod>` (or prefix `Read`/`Create`/`Describe` without `-strict-reply-acl`), `Read`/`Describe` declared `x-conduktor-read-model` topics, and `Write`/`Describe` `http.results.<svc>` *only* when `observe` mode is active (`-strict-observe-acl`). |
| `hok-bridge-<svc>` | `Read`/`Describe` `http.requests.<svc>`, `Write`/`Describe` `http.responses.*`, `Read`/`Write`/`Describe` `http.results.<svc>` (`D21` warm cutover seeding), `Read`/`Write`/`Describe`/`DescribeConfigs` `http.bridge-state.<svc>`, `Read`/`Write`/`Describe` `http.bridge-layout.<svc>`, group `hok-bridge.<svc>`, `transactionalId` prefix `hok-bridge.<svc>.` — **isolated to `<svc>` only**. |
| `hok-deriver-<svc>` | `Read`/`Describe` `http.results.<svc>`, `Write`/`Describe` `http.event-failures.<svc>`, `Read`/`Write`/`Describe` `http.event-dedup.<svc>`, `Write`/`Describe` derived CloudEvent topics, group `hok-deriver.<svc>`, `transactionalId` prefix `hok-deriver.<svc>.`. |
| `hok-audit` | Strictly read-only (`Read`, `Describe`) on `http.requests.<svc>`, `http.results.<svc>`, and group `hok-audit` (**zero** `Write` or `Create` permissions). |

> **KEDA Authentication Note:** When KEDA Kafka-lag autoscaling is enabled on mTLS/SASL clusters, create a KEDA `TriggerAuthentication` referencing the service's `hok-bridge-<svc>` Secret and pass its name in `bridgeDefaults.keda.authenticationRef` (or `services[*].bridge.keda.authenticationRef`).

### 4.2 Layer Multipoint Governance with `hok conduktor`

```bash
hok conduktor \
  -cluster amq-streams \
  -owner commerce-platform \
  -env prod \
  -replication-factor 3 \
  -mask-vcluster ai-agents \
  -out gitops/conduktor-governance.yaml \
  orders=api/orders.openapi.yaml \
  payments=api/payments.openapi.yaml
```

---

## 5. Kubernetes Gateway API (`HTTPRoute`) & Service Mesh Integration

**`hok gateway-api`** compiles your OpenAPI contract into **`gateway.networking.k8s.io/v1` `HTTPRoute`** manifests (automatically sharding contracts exceeding Gateway API's 16-rule / 128-match CRD limits):

```bash
hok gateway-api \
  -namespace hok \
  -parent openshift-default \
  -parent-namespace openshift-ingress \
  -gateway-service hok-gateway \
  -gateway-port 8080 \
  -hostnames orders.apps.ocp-prod.example.com \
  -direct-reads \
  -upstream-service orders:8081 \
  -out gitops/orders-httproute.yaml \
  api/orders.openapi.yaml
```

*(If generating the `HTTPRoute` in an application namespace such as `-namespace commerce` while `hok-gateway` runs in `hok`, add `-gateway-namespace hok` and create a Gateway API `ReferenceGrant` in `hok` permitting `commerce` `HTTPRoute`s.)*

Routing & Conformance behavior:
- **Conformance levels:** `Exact` and `PathPrefix` path matches are Gateway API **Core**; HTTP `method` matching is **Extended** (supported by Envoy Gateway, Istio, OpenShift Service Mesh 3, Cilium, Kong); `-path-match regex` uses `RegularExpression` (**ImplementationSpecific**).
- **Safe `-direct-reads` split:** Transported mutations (`POST`, `PUT`, `PATCH`, `DELETE`), `x-conduktor-read-model` projected `GET`/`HEAD`s, and `GET`/`HEAD /_hok/requests/*` (`async` status) route through `hok-gateway`. With `-direct-reads`, only unambiguous non-prefix `GET`/`HEAD` routes (`Exact` literal paths in `auto` mode, or anchored `RegularExpression` in `regex` mode) bypass `hok-gateway` directly to `-upstream-service` — never emitting coarse `PathPrefix` direct rules that could collide with projected subpaths or expose undeclared routes. Note that bypassed direct reads go straight to the upstream Service (so upstream or service-mesh mTLS handles authentication on those direct reads).

### Delegating Caller Identity to Istio / Linkerd / OpenShift Service Mesh

When your service mesh enforces mTLS SPIFFE identities and injects a verified caller header (while stripping external spoofed headers at ingress):

```yaml
gateway:
  auth:
    mode: "trusted-header"
    trustedHeader: "X-Authenticated-Caller" # Required when mode="trusted-header"
    trustedInstanceHeader: "X-Authenticated-Instance"
```

---

## 6. Self-Service `BridgedService` Kubernetes Operator (`hok.conduktor.io/v1alpha1`)

When 20+ product squads share a cluster and you want application teams to onboard HTTP microservices without editing the central Helm `values.yaml`, enable the namespace-scoped **`hok-operator`** (`--set operator.enabled=true`; add `--set operator.manageStrimzi=true --set operator.manageGatewayAPI=true` when delegating Strimzi and Gateway API CR generation to the operator).

The chart installs the [`BridgedService` CRD](../charts/http-over-kafka/crds/bridgedservices.hok.conduktor.io.yaml) (`kubectl get hoksvc`) and a pure-Go (`CGO_ENABLED=0`, OpenShift `restricted-v2` compliant) Server-Side Apply controller that reconciles child workloads and projects live routing metadata (`_services.json` + `<svc>.openapi.yaml`) into `<fullname>-dynamic-specs` (`HOK_DYNAMIC_SPEC_DIR`) for zero-restart Gateway onboarding:

```yaml
apiVersion: hok.conduktor.io/v1alpha1
kind: BridgedService
metadata:
  name: orders
  namespace: hok
spec:
  upstream: "http://orders.commerce.svc:8081"
  openapiConfigMap:
    name: orders-contract
    key: orders.openapi.yaml
  bridge:
    replicas: 2
    stateDir: "/var/lib/hok/state"
    stateSizeLimit: "2Gi"
  deriver:
    enabled: true
  strimzi:
    enabled: true
    cluster: amq-streams
    partitions: 6
    replicationFactor: 3
  httpRoute:
    enabled: true
    parentName: openshift-default
    parentNamespace: openshift-ingress
    hostnames:
      - orders.apps.ocp-prod.example.com
```

- **Fail-safe OpenAPI gate:** If a squad pushes an invalid OpenAPI contract, `hok-operator` sets `.status.phase = "InvalidContract"` (`Ready=False`) and preserves the last-known-good service contract in `<fullname>-dynamic-specs` while leaving running Bridge/Deriver pods untouched.
- **Multi-CR Strimzi union & safe cleanup:** Across all Strimzi-enabled `BridgedService` CRs targeting the same cluster, `hok-operator` reconciles a unified `KafkaUser/hok-gateway` holding the union of service ACLs. Child `Deployment`s, `PodDisruptionBudget`s, per-service `KafkaUser`s, and `HTTPRoute`s carry controller `ownerReferences` and CR-UID labels for automatic cleanup on rename or `kubectl delete hoksvc orders` (Strimzi `KafkaTopic`s are retained when toggling `strimzi.enabled: false` to prevent accidental topic/data loss).
