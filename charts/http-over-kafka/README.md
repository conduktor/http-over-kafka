# http-over-kafka Helm Chart

Cloud-native, multi-instance **Kubernetes & Red Hat OpenShift** chart for **`http-over-kafka`** (published to `oci://ghcr.io/conduktor/charts/http-over-kafka`):

- **Multi-Instance Gateway (`templates/gateway-deployment.yaml`, `templates/gateway-service.yaml`)**: Deploys a multi-replica `StatefulSet` (`replicas: 2` by default, `podManagementPolicy: Parallel`; supports `replicas: 0` for bridge-first bootstrap or private-VPC bridge-only releases) so each pod receives a deterministic ordinal identity (`<fullname>-gateway-0`, `<fullname>-gateway-1`, ...) for stable `http.responses.<instance>` reply topics (SPEC.md D11).
- **Multi-Instance Provider Bridges & Domain Event Derivers (`templates/bridges.yaml`)**: Deploys `bridge-<service>` (`replicas: 2` by default, or `bridge.enabled: false` when running `bridge` as a `127.0.0.1` localhost sidecar inside the upstream Pod) plus optional `deriver-<service>` (`Recreate` strategy for immediate transactional producer fencing).
- **First-Class Kafka TLS / Strimzi mTLS Isolation**: `kafka.tls.caSecretName` mounts the cluster CA and per-component `kafkaClientSecretName` mounts dedicated Strimzi `KafkaUser` Secrets (`hok-gateway`, `hok-bridge-<svc>`, `hok-deriver-<svc>`, `hok-audit`) with automatic live cert rotation.
- **Red Hat OpenShift `restricted-v2` & Visual UI (`values.schema.json`, `templates/route.yaml`)**: Setting `openshift.enabled: true` omits fixed `runAsUser`/`runAsGroup`/`fsGroup` from Pod and container specs so OpenShift `restricted-v2` SCC assigns namespace-scoped UIDs and `GID=0` without `anyuid`. Includes native OpenShift edge-TLS `Route` (`route.openshift.io/v1`), UBI 9 Micro image tag support (`<version>-ubi9`), Go native FIPS 140-3 (`GODEBUG=fips140=on`), and `values.schema.json` for automatic visual forms in OpenShift Developer Catalog.
- **Gateway API, Ingress & Least-Privilege Identity (`templates/httproute.yaml`, `templates/ingress.yaml`, `templates/serviceaccount.yaml`)**: Supports Kubernetes Gateway API `HTTPRoute` (`gateway.networking.k8s.io/v1`), `Ingress` (`networking.k8s.io/v1`), Service Mesh `trusted-header` caller auth, and isolated per-component `ServiceAccount`s (`automountServiceAccountToken: false`).

For full production topologies, bridge-first initial cutover (`SPEC D14`), **Strimzi / Red Hat AMQ Streams GitOps (`hok strimzi`)**, and **Gateway API (`hok gateway-api`)**, read **[`docs/KUBERNETES_OPENSHIFT.md`](../../docs/KUBERNETES_OPENSHIFT.md)**.

## Prerequisites & Cryptographic Role Separation (D10)

```bash
hok keygen -role gateway -kid gateway-1
hok keygen -role bridge  -kid bridge-1

kubectl create namespace hok

kubectl -n hok create secret generic hok-gateway-signing \
  --from-literal=HOK_GATEWAY_SIGNING_KEY="gateway-1:<seed>"

kubectl -n hok create secret generic hok-bridge-signing \
  --from-literal=HOK_BRIDGE_SIGNING_KEY="bridge-1:<seed>"

kubectl -n hok create secret generic hok-trusted-keys \
  --from-literal=HOK_TRUSTED_GATEWAY_KEYS="gateway-1:<pub>" \
  --from-literal=HOK_TRUSTED_BRIDGE_KEYS="bridge-1:<pub>"
```

## Vanilla Kubernetes Installation (OCI)

```bash
helm upgrade --install hok oci://ghcr.io/conduktor/charts/http-over-kafka \
  --version 0.3.0 \
  --namespace hok \
  --set fullnameOverride="hok" \
  --set kafka.brokers="kafka.kafka.svc.cluster.local:9092" \
  --set identity.trustedKeys.existingSecret="hok-trusted-keys" \
  --set gateway.jwt.issuer="https://idp.example.com" \
  --set gateway.jwt.audience="http-over-kafka" \
  --set gateway.jwt.jwksUrl="https://idp.example.com/.well-known/jwks.json"
```

## Red Hat OpenShift 4.x + AMQ Streams mTLS + FIPS 140-3 Example

```yaml
fullnameOverride: "hok"

openshift:
  enabled: true

image:
  tag: "0.3.0-ubi9"

kafka:
  brokers: "amq-streams-kafka-bootstrap.kafka.svc:9093"
  tls:
    enabled: true
    caSecretName: "amq-streams-cluster-ca-cert"
  extraEnv:
    - name: GODEBUG
      value: "fips140=on"

identity:
  trustedKeys:
    existingSecret: "hok-trusted-keys"

gateway:
  replicas: 3
  kafkaClientSecretName: "hok-gateway"
  jwt:
    issuer: "https://sso.example.com/realms/prod"
    audience: "http-over-kafka"
    jwksUrl: "https://sso.example.com/realms/prod/protocol/openid-connect/certs"
  openshiftRoute:
    enabled: true
    host: "orders.apps.ocp.example.com"
    tls:
      enabled: true
      termination: edge

bridgeDefaults:
  stateDir: /var/lib/hok/state
  stateSizeLimit: 2Gi
  keda:
    enabled: true
    minReplicaCount: 2
    lagThreshold: 50

serviceMonitor:
  enabled: true

networkPolicy:
  enabled: true
```
