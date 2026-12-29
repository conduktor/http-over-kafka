# http-over-kafka Helm Chart

Production Kubernetes deployment chart for **http-over-kafka**:

- **Gateway (`templates/gateway-deployment.yaml`, `templates/gateway-service.yaml`)**: HTTP entry point routing `GET`/`HEAD`/`OPTIONS` directly and transporting mutations (`POST`/`PUT`/`PATCH`/`DELETE`) over Kafka (`http.requests.<svc>` -> `http.responses.<instance>`).
- **Provider Bridges & Domain Event Derivers (`templates/bridges.yaml`)**: Deploys `bridge-<service>` for every entry in `.Values.services` (enforcing at-most-once HTTP side effects and writing authenticated `http.results.<svc>`), plus optional `deriver-<service>` turning authenticated `Results` into CloudEvents 1.0 Kafka domain events.
- **Mutation Stream Auditor (`templates/audit-deployment.yaml`)**: Optional independent audit consumer streaming verified commands and results as JSON lines.
- **OpenAPI Contracts (`templates/specs-configmap.yaml`)**: Mounts `<service>.openapi.yaml` contracts into `/etc/hok/specs` across gateway, bridge, and deriver pods.
- **Prometheus ServiceMonitor (`templates/servicemonitor.yaml`)**: Optional Prometheus Operator `ServiceMonitor`.

## Prerequisites & Cryptographic Role Separation (D10)

Generate distinct Ed25519 key pairs for the `gateway` and `bridge` roles using `hok keygen`:

```bash
hok keygen -role gateway -kid gateway-1
# Outputs HOK_GATEWAY_SIGNING_KEY and HOK_TRUSTED_GATEWAY_KEYS

hok keygen -role bridge -kid bridge-1
# Outputs HOK_BRIDGE_SIGNING_KEY and HOK_TRUSTED_BRIDGE_KEYS
```

Create role-isolated Kubernetes Secrets so the gateway never holds the bridge signing key and bridges never hold the gateway signing key:

```bash
kubectl create secret generic hok-gateway-signing \
  --from-literal=HOK_GATEWAY_SIGNING_KEY="gateway-1:<seed>"

kubectl create secret generic hok-bridge-signing \
  --from-literal=HOK_BRIDGE_SIGNING_KEY="bridge-1:<seed>"

kubectl create secret generic hok-trusted-keys \
  --from-literal=HOK_TRUSTED_GATEWAY_KEYS="gateway-1:<pub>" \
  --from-literal=HOK_TRUSTED_BRIDGE_KEYS="bridge-1:<pub>"
```

## Installation

```bash
helm install hok ./charts/http-over-kafka \
  --set kafka.brokers="kafka.kafka.svc.cluster.local:9092" \
  --set identity.trustedKeys.existingSecret="hok-trusted-keys" \
  --set gateway.jwt.issuer="https://idp.example.com" \
  --set gateway.jwt.audience="http-over-kafka" \
  --set gateway.jwt.keys="idp-1:<ed25519-pub-base64>"
```

## Custom Services & OpenAPI Contracts

Provide OpenAPI contracts either via `--set-file` into `specsConfigMap.files` or inline per service:

```yaml
services:
  - name: orders
    upstream: "http://orders.default.svc.cluster.local:8081"
    bridge:
      replicas: 2
    deriver:
      enabled: true
      replicas: 1
  - name: payments
    upstream: "http://payments.default.svc.cluster.local:8082"
    bridge:
      replicas: 2
    deriver:
      enabled: true

specsConfigMap:
  existingConfigMap: "my-openapi-contracts" # Contains orders.openapi.yaml, payments.openapi.yaml

schemaRegistry:
  url: "http://schema-registry.kafka.svc.cluster.local:8081"
  subjectStrategy: "auto"

audit:
  enabled: true

serviceMonitor:
  enabled: true
```
