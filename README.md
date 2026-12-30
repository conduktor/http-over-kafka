# http-over-kafka

**Turn your existing HTTP microservices into a real-time Kafka event backbone — without changing a line of service code.**

[![CI](https://github.com/conduktor/http-over-kafka/actions/workflows/ci.yml/badge.svg)](https://github.com/conduktor/http-over-kafka/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)
[![Go](https://img.shields.io/badge/go-1.27-00ADD8.svg)](go.mod)

**Website:** https://conduktor.github.io/http-over-kafka/ · **[Launch Blog Post](https://conduktor.github.io/http-over-kafka/blog.html)** · **[Engineering & Trust Proofs](https://conduktor.github.io/http-over-kafka/trust.html)** · **Open Source by [Conduktor](https://www.conduktor.io)**

![Live End-to-End HTTP-over-Kafka Flow](docs/live-demo.svg)

`http-over-kafka` sits between your HTTP callers and your HTTP services. Callers still send `POST /orders` and still receive the service's exact `201 Created`. The service still receives a plain HTTP request. Neither imports a Kafka client. Underneath, every mutation (`POST`, `PUT`, `PATCH`, `DELETE`) becomes a cryptographically signed, durable record in Kafka, and the business events declared in your OpenAPI 3.0/3.1 contract (`OrderCreated`) stream out as CloudEvents in real time.

---

## Why

In most enterprises, 80% of business facts (an order placed, a payment captured, an address updated) happen inside synchronous HTTP calls and vanish once the response is sent. Getting that live reality into Kafka for analytics, fraud detection, partner feeds, and AI agents usually forces a bad trade-off:

| Approach | Service code changes | Caller identity (`who`) | Failed attempts (`4xx` / fraud) | Business semantics | Drop-in idempotency |
|---|---|---|---|---|---|
| **Rewrite services + Outbox** | 12–18 months, team by team | Manual | Usually dropped | Clean domain events | Manual per service |
| **Database CDC (Debezium)** | None (needs DB replication access) | Lost | Lost | Raw SQL table rows | No |
| **API Gateway Kafka Loggers** | None | Sometimes | Mixed with successes | Lossy HTTP access logs | No |
| **`http-over-kafka`** | **Zero** | **Signed on every record** | **Recorded as `Failed`, never as bogus events** | **CloudEvents + AsyncAPI 3.0 from OpenAPI** | **Built-in 24h `Idempotency-Key` & at-most-once** |

---

## Adopt progressively: `observe` → `sync` → `async`

You do not need to put Kafka in your synchronous critical path on Day 1. Pick the delivery mode per service (`HOK_DEFAULT_MODE`) or per operation (`x-conduktor-mode` in OpenAPI):

1. **`observe` (Day 1 — Zero Risk):** Proxies HTTP calls directly to the upstream service. If Kafka is down or unreachable, HTTP traffic keeps working unaffected. Validated outcomes (`observed-result.v1`) and `OrderCreated` CloudEvents stream to Kafka asynchronously. No `bridge` deployment needed.
2. **`sync` (Critical Mutations):** Writes a signed command to Kafka *before* the upstream service is touched. A transactional `bridge` executes the service **at most once**, replays `Idempotency-Key` retries for 24h (`Idempotent-Replayed: true`), and returns an explicit `502 outcome_unknown` on mid-call crash — never a silent double charge.
3. **`async` (`202 Accepted` & Zero-Inbound-Port DMZ Bridge):** Validates and commits the signed command to Kafka (`acks=all`), returning `202 Accepted` immediately with `Location: /_hok/requests/{requestId}` to poll completion. Absorbs traffic spikes and bridges DMZ-to-private networks with outbound-only Kafka connections.

`GET`, `HEAD`, and `OPTIONS` go straight to the service by default and never write to Kafka — or can optionally serve materialized CQRS projections directly from Kafka when an operation declares `x-conduktor-read-model`. For brownfield specs that do not cover every legacy endpoint yet, `HOK_PASSTHROUGH_UNDECLARED=true` forwards undeclared routes directly after caller authentication and credential stripping.

---

## Everything that comes with it for free

- **Business events, JSON Schema / Avro / Protobuf & AsyncAPI 3.0 from OpenAPI:** Declare `x-conduktor-event` in YAML (with `format: json | avro | protobuf`, or generate mappings in seconds with `hok suggest`). Generate typed JSON Schemas, Apache Avro `.avsc`, Protocol Buffers `.proto`, and an **AsyncAPI 3.0** specification (`hok asyncapi`), auto-register schemas in any Confluent-compatible Schema Registry (`HOK_SCHEMA_REGISTRY_URL`), and emit Confluent Wire Format (`0x00 + 4-byte schemaId`) with live hot-reload.
- **Commands ≠ Results ≠ Business Events:** A `POST /orders` that fails with `400` produces a `CreateOrderFailed` result (visible to fraud/ops/audit), and **zero** `OrderCreated` event.
- **3-Tier Governance, Legacy ERP Protection & AI Agent `On-Behalf-Of` Lineage (`x-conduktor-policy`):**
  1. *Caller & AI Agent Guardrails:* Enforce `requireIdempotencyKey: true`, `allowedCallers`, and per-caller token-bucket `callerRateLimitRPS` (`429 Retry-After`) globally (`HOK_POLICY_*`), per service, or per operation to stop runaway agent retry loops, while binding RFC 8693 JWT `act.sub` / `X-Delegating-Subject` and `X-Agent-Session-Id` into Ed25519-signed commands, results, and `hok-audit` entries.
  2. *Fragile Upstream Shielding:* Smooth spikes into legacy ERPs via `upstreamRateLimitRPS`, dynamic `maxInflight`, a `circuitBreaker` (fail-fast in `sync`, pausing Kafka partitions in `async`), and exponential `asyncRetry` routing exhausted commands transactionally to `http.dlq.<service>`.
  3. *Day-2 DLQ Operations & Inbound HMAC Webhooks:* Inspect and transactionally replay `http.event-failures.<svc>` and `http.dlq.<svc>` with `hok dlq list | inspect | replay`. Ingest Stripe, GitHub, Shopify, and Slack webhooks natively via `x-conduktor-webhook` (constant-time HMAC-SHA256, replay-window checks, secret rotation, auto-extracted `Idempotency-Key`) and deliver signed `ModeAsync` completion callbacks (`x-conduktor-callback` / `X-Callback-Url`).
- **Cryptographic audit & zero caller secrets in Kafka:** Every record is signed with Ed25519 (per-role and per-service `<service>@<kid>:<pub>` keys for both bridges and gateways). Caller `Authorization`, `Cookie`, API keys, webhook MAC headers, and every credential declared in OpenAPI `securitySchemes` are stripped before Kafka.
- **Disk-backed dedup store, bounded indexed CQRS & live SSE:** Enable `HOK_STATE_DIR` on `bridge` for pure-Go (`CGO_ENABLED=0`) cold payload offload from RAM plus Ed25519-signed incremental changelog checkpoints (`O(delta)` rebalance/restart recovery), and automatically degrade oversized post-execution payloads safely even on default 1 MiB (`max.message.bytes=1048588`) Kafka topics. Declare `x-conduktor-read-model` on selected `GET` endpoints with `O(1)` bounded LRU (`maxEntities` / `maxBytes`), `O(1)` secondary hash indexes (`indexFields`), `ETag`/`304`, and real-time Server-Sent Events (`Accept: text/event-stream`).
- **Zero-Trust End-to-End TLS/mTLS & SRE Observability:** Live-reloading inbound HTTPS/mTLS (`HOK_TLS_*`) and outbound upstream HTTPS/mTLS (`HOK_UPSTREAM_TLS_*`), Kafka TLS/mTLS and SASL (`PLAIN`, `SCRAM-SHA-256/512`, `OAUTHBEARER`), Prometheus runtime/audit/queue-age/disk metrics, bundled Grafana dashboard & `PrometheusRule` alerts, and a multi-namespace `BridgedService` Kubernetes/OpenShift Operator (`charts/http-over-kafka`).

### From Point-to-Point HTTP to Governed Multipoint Kafka

An HTTP call between two services was only ever seen by those two services. Once `http-over-kafka` turns mutations into a Kafka backbone consumed by analytics, AI agents, and external partners, it becomes **multipoint data**. Pairing `http-over-kafka` with **[Conduktor Gateway (Protect)](https://www.conduktor.io)** and **[Conduktor Console](https://www.conduktor.io)** adds zero-code field-level encryption, dynamic per-consumer PII masking (e.g., masked for AI agents, cleartext for fulfillment/finance), data quality guardrails, Partner Zones, and an application-owned Data Catalog.

Generate declarative Conduktor GitOps manifests (`Application`, `Topic`, and Gateway `DataQualityPlugin` / `FieldLevelDataMaskingPlugin` `Interceptor`s) directly from your OpenAPI spec with `hok conduktor`, and run the turn-key live demo in [`examples/conduktor-gateway/`](examples/conduktor-gateway/README.md).

---

## Quick start (2 minutes)

All you need is Docker.

```sh
# 1. Start Kafka, two plain HTTP services, http-over-kafka, a live playground and Conduktor Console
curl -fsSL https://conduktor.github.io/http-over-kafka/quickstart.yml | docker compose -f - up -d --wait

# 2. Call the gateway like any HTTP client would
curl -i localhost:8080/orders -H 'Host: orders' \
  -H "Authorization: Bearer $(curl -s localhost:8090/token)" \
  --json '{"customerId":"c-1","items":[{"sku":"A1","quantity":2}]}'
# HTTP/1.1 201 Created

# 3. Watch the Command, Result and OrderCreated CloudEvent land in Kafka
open http://localhost:8090   # Live playground
open http://localhost:8088   # Conduktor Console (admin@example.com / Admin_1234!)

# Clean up
docker compose -p http-over-kafka-quickstart down -v
```

---

## Architecture & Components

![Architecture](docs/architecture.svg)

| Binary | Role |
|---|---|
| **`gateway`** | HTTP entry point. Authenticates callers (OIDC/JWKS, static JWT keys, service-mesh trusted header, or anonymous dev mode), resolves OpenAPI 3.0/3.1 routes, strips caller secrets, proxies `GET`/`HEAD` directly (or serves `x-conduktor-read-model` Kafka projections), and executes mutations in `observe`, `sync`, or `async` mode. |
| **`bridge`** | Transactional Kafka consumer per service (for `sync` and `async` modes). Calls upstream over plain HTTP at most once per request, maintains zstd-compressed 24h idempotency state (in-memory or disk-backed via `HOK_STATE_DIR` with signed incremental checkpoints), and commits `Response` + `Result` + state atomically. |
| **`deriver`** | Consumes `http.results.<svc>` in `read_committed` transactions, optionally registers event JSON Schemas in Schema Registry, and emits binary-mode CloudEvents where `x-conduktor-event` matches. |
| **`audit`** | Independent consumer of `http.requests.*` and `http.results.*`: verifies Ed25519 signatures and outputs who called what, with which outcome and authenticity verdict, without logging bodies or PII. |
| **`operator`** | Optional single-namespace or cluster-scoped (`ClusterRole` + `watchNamespaces`) Kubernetes & OpenShift controller (`BridgedService` CRD `hok.conduktor.io/v1alpha1`) reconciling self-service OpenAPI contracts into Bridge/Deriver Deployments, Strimzi CRDs, and Gateway API `HTTPRoute`s via Server-Side Apply. |
| **`hok`** | Unified developer, Day-2 ops & GitOps CLI (`curl -fsSL https://conduktor.github.io/http-over-kafka/install.sh \| sh`): `validate`, `suggest` (`--ai`), `asyncapi`, `schemas` (`-format json\|avro\|protobuf --register`), `dlq` (`list\|inspect\|replay`), `conduktor`, `strimzi`, `httproute` (`gateway-api`), `keygen`, `devtoken`, and `version`. |

![Sequence](docs/sequence.svg)

---

## Onboarding an existing HTTP service with `hok`

1. **Suggest `x-conduktor-event` mappings from your OpenAPI 3.0 or 3.1 file:**

```sh
go run ./cmd/hok suggest --diff api/payments.openapi.yaml
go run ./cmd/hok suggest --write api/payments.openapi.yaml   # add --ai to refine with an LLM
```

Example OpenAPI mapping:

```yaml
paths:
  /orders:
    post:
      operationId: createOrder
      x-conduktor-mode: observe     # Day 1 zero-risk; drain deriver then switch to sync or async
      x-conduktor-event:
        on: 201
        topic: orders.events
        type: OrderCreated
        key: $.response.body.id
        value:
          id: $.response.body.id
          customerId: $.request.body.customerId
          items: $.request.body.items
```

2. **Generate downstream AsyncAPI 3.0 contracts, register JSON Schemas & emit Conduktor / Strimzi / Gateway API GitOps manifests:**

```sh
go run ./cmd/hok asyncapi api/orders.openapi.yaml > orders.asyncapi.yaml
go run ./cmd/hok schemas --register http://localhost:8081 api/orders.openapi.yaml
go run ./cmd/hok conduktor --mask-fields customerId,email --mask-vcluster ai-agents api/orders.openapi.yaml > orders.conduktor.yaml
go run ./cmd/hok strimzi -cluster amq-prod -namespace kafka api/orders.openapi.yaml > orders.strimzi.yaml
go run ./cmd/hok gateway-api -parent istio-gateway -hostnames orders.example.com -direct-reads -upstream-service orders:8081 api/orders.openapi.yaml > orders.httproute.yaml
```

3. **Generate production signing keys (including per-service bridge keys):**

```sh
go run ./cmd/hok keygen -role gateway -kid gw-prod-1
go run ./cmd/hok keygen -role bridge -service orders -kid ord-br-1
```

4. **Deploy on Kubernetes or Red Hat OpenShift (`restricted-v2`, UBI 9, FIPS 140-3, OCI Helm):**
   Read **[`docs/KUBERNETES_OPENSHIFT.md`](docs/KUBERNETES_OPENSHIFT.md)** and [`charts/http-over-kafka`](charts/http-over-kafka/README.md) for multi-instance HA topologies, `127.0.0.1` localhost sidecar bridges, OpenShift `restricted-v2` SCC + `Route` + `values.schema.json` visual catalog setup, Red Hat AMQ Streams / Strimzi ACL automation, and Service Mesh integration.

---

## Guarantees (`sync` mode)

| Situation | Caller receives | Service called |
|---|---|---|
| Normal | the service's status, headers and body, byte for byte | once |
| Service answers `4xx`/`5xx` | that answer, unchanged (`Failed` result, no business event) | once |
| Gateway deadline passes | `504` + `X-Request-Id` | once, later |
| Retry with the same `Idempotency-Key` | original answer + `Idempotent-Replayed: true` | no |
| Same `Idempotency-Key`, different payload | `422 idempotency_key_reused` | no |
| Bridge crashes after calling the service | `502 outcome_unknown` (never silently retried unless `PUT`/`DELETE`/`x-conduktor-retry-safe`) | once |
| Kafka refuses the command | `503 transport_unavailable` (guaranteed not applied) | no |
| Forged response or cross-service bridge key | dropped; waiter keeps waiting for genuine response | once |

Full design decisions (`D1`–`D27`) are documented in [docs/SPEC.md](docs/SPEC.md).

---

## Verification & Benchmarks

All tests run against real Apache Kafka 4.4.0 brokers (zero mocks):

```sh
make test                                           # unit + Testcontainers integration suite
./scripts/bench-rf3.sh                              # 3-broker KRaft RF=3 (min.insync.replicas=2) latency + broker SIGKILL failover

docker compose -f e2e/compose.yaml up -d --wait
go test -tags e2e ./e2e -count=1 -v -timeout 90m    # chaos oracle, crash-at-every-step, forgery & operator reset attacks
```

### Latency

Added latency compared with calling the service directly (`POST /orders`, Apple M4 Max, Docker):

- **Single broker (`RF=1`, containerized):** `+2.1 ms` P50 / `+3.4 ms` P99 at `c=1`; `+6.2 ms` P50 / `+12.5–15 ms` P99 at `c=8` (~1,300 req/s).
- **Three-broker KRaft cluster (`RF=3`, `min.insync.replicas=2`):** reproduce on your hardware and verify zero-double-debit survival across a mid-flight broker `SIGKILL` with `./scripts/bench-rf3.sh`.
- **`observe` mode:** `~0 ms` Kafka overhead on the HTTP critical path (direct HTTP proxy + non-blocking async emission).

---

## Contributing & Security

See [CONTRIBUTING.md](CONTRIBUTING.md) and [SECURITY.md](SECURITY.md). Open roadmap items are tracked in [GitHub Issues](https://github.com/conduktor/http-over-kafka/issues).

## License

[Apache License 2.0](LICENSE).
