# http-over-kafka Helm Chart

Cloud-native, multi-instance Kubernetes chart for **http-over-kafka**:

- **Multi-Instance Gateway (`templates/gateway-deployment.yaml`, `templates/gateway-service.yaml`)**: Deploys a multi-replica `StatefulSet` (`replicas: 2` by default, `podManagementPolicy: Parallel`) so each pod receives a deterministic ordinal identity (`<fullname>-gateway-0`, `<fullname>-gateway-1`, ...) for stable `http.responses.<instance>` reply topics (SPEC.md D11) and zero orphan topics across rolling updates.
- **Multi-Instance Provider Bridges & Domain Event Derivers (`templates/bridges.yaml`)**: Deploys `bridge-<service>` (`replicas: 2` by default, sharing Kafka partitions with anti-affinity across nodes) plus optional `deriver-<service>` (`Recreate` strategy for immediate transactional producer fencing). All containers expose `/healthz`, `/readyz`, and `/metrics` on port `9080` and emit uniform JSON logs on `stderr`.
- **Live Hot-Reload**: Mounted OpenAPI `ConfigMap` contracts (`/etc/hok/specs/<service>.openapi.yaml`) and `cert-manager` Kafka mTLS client certificates are automatically hot-reloaded without restarting pods.
- **Resilience, Autoscaling & Zero-Trust Networking**:
  - `PodDisruptionBudget` (`templates/pdb.yaml`) enabled by default for multi-replica gateways and bridges.
  - `HorizontalPodAutoscaler` (`templates/hpa.yaml`) for gateway HTTP scaling (`gateway.autoscaling.enabled`).
  - **KEDA** `ScaledObject` (`templates/keda.yaml`) for Kafka consumer-lag autoscaling on bridges (`bridgeDefaults.keda.enabled`), bounded automatically by `kafka.partitions`.
  - `ServiceMonitor` + `PodMonitor` (`templates/servicemonitor.yaml`) scraping every `gateway`, `bridge`, `deriver`, and `audit` pod.
  - `NetworkPolicy` (`templates/networkpolicy.yaml`) locking down ingress to HTTP `:8080` and admin/metrics `:9080`.

## Prerequisites & Cryptographic Role Separation (D10)

Generate distinct Ed25519 key pairs for the `gateway` and `bridge` roles using `hok keygen`:

```bash
hok keygen -role gateway -kid gateway-1
hok keygen -role bridge -kid bridge-1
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

## High-Availability & Autoscaling Example

```yaml
gateway:
  kind: StatefulSet
  replicas: 3
  pdb:
    enabled: true
    maxUnavailable: 1
  autoscaling:
    enabled: true
    minReplicas: 3
    maxReplicas: 10
    targetCPUUtilizationPercentage: 70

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
