# Transparent HTTP-over-Kafka Gateway — POC spec

> Use Kafka as an invisible internal transport for HTTP calls, then use that traffic to build a durable stream of mutations and, where possible, business events.

A `POST /orders` stays an **HTTP command carried by Kafka**. It only becomes `OrderCreated` after successful processing.

## 1. Goal

Two ordinary HTTP applications talk to each other without knowing Kafka exists.

```text
Application A ─HTTP─▶ Gateway ─cmd─▶ Kafka ─▶ Provider Bridge ─HTTP─▶ Application B
Application A ◀─HTTP─ Gateway ◀─resp─ Kafka ◀─ Provider Bridge ◀─HTTP─ Application B
```

For A: `POST https://orders.internal/orders → 201 Created`. For B: `POST /orders → 201 Created`. Neither depends on Kafka.

## 2. Internal protocol

```text
HTTP request → CommandEnvelope → Kafka → HTTP request → HTTP response → ResponseEnvelope → Kafka → HTTP response
```

CommandEnvelope (indicative):

```json
{
  "requestId": "01K...",
  "service": "orders",
  "operationId": "createOrder",
  "method": "POST",
  "path": "/orders",
  "caller": { "application": "checkout", "instance": "checkout-prod" },
  "headers": { "content-type": "application/json" },
  "body": { "sku": "A123", "quantity": 2 },
  "idempotencyKey": "abc",
  "traceId": "..."
}
```

Topics: `http.requests.<service>` (commands), `http.responses` (responses). ResponseEnvelope: `{ requestId, status, headers, body }`.

## 3. Command ≠ result ≠ event

| Concept | Example | Source |
|---|---|---|
| COMMAND | `CreateOrderRequested` | directly from HTTP |
| RESULT | `CreateOrderSucceeded` / `Failed` | automatic, infrastructure |
| DOMAIN EVENT | `OrderCreated` | requires business semantics → explicit mapping |

A POST can return 400, 409, 500. Calling it an "event" would be wrong.

## 4. Durable mutation stream

Kafka naturally holds `POST /orders`, `PUT /customer/42`, `PATCH /payment/123`, `DELETE /cart/56`. Independent consumers (audit, analytics) plug into it without changing A or B.

```text
ephemeral HTTP traffic → durable, replayable mutation stream
```

## 5. Business mapping

OpenAPI already provides `operationId`, method, path, schemas. Extension:

```yaml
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

AI can **propose** this mapping. It never decides on its own that `POST /foo → FooCreated`: HTTP does not carry enough semantics.

## 6. GET

By default, direct HTTP passthrough. Mutations (POST/PUT/PATCH/DELETE) → Kafka. Same hostname, same API for the client; only the internal transport changes.

## 7. Materialized GET (`x-conduktor-read-model`)

Opt-in projection of a Kafka event or compacted stream into an in-gateway materialized view so selected `GET` endpoints can be served at sub-millisecond latency without hitting upstream (or with zero upstream in DMZ topologies). Never automatic: requires an explicit `x-conduktor-read-model` declaration in OpenAPI (`D20`).

## 8. POC scope

| Feature | POC |
|---|---|
| HTTP/JSON, OpenAPI | yes |
| POST / PUT / PATCH / DELETE via Kafka | yes |
| GET | direct passthrough |
| HTTP response via Kafka | yes |
| Identity, correlation ID, timeout, idempotency | yes |
| Retries | limited |
| WebSocket/SSE, streaming bodies, multipart | no |
| Business events | explicit mapping only |
| Materialized GET | next phase |

## 9. The four problems to test

- **Latency**: `A → Gateway → Kafka → bridge → B → bridge → Kafka → Gateway → A`. Measure P50/P95/P99 against a direct call. +10 ms = very interesting; +100 ms = limited use cases.
- **Delivery semantics**: B processes `POST /charge-card`, the bridge crashes before writing the response, Kafka redelivers → double charge. `exactly-once HTTP side effect ≠ Kafka exactly-once`. This needs requestId + idempotency key + dedup store. **Problem #1 of the POC.**
- **Timeouts**: `client timed out ≠ command cancelled`. The semantics must be defined precisely.
- **Identity**: never copy `Authorization: Bearer` into Kafka. The gateway authenticates (JWT → ApplicationInstance) and produces a signed internal identity; the bridge verifies it, then rebuilds the identity B expects.

## 10. Product question

> Can we make Kafka fully invisible, preserve HTTP semantics well enough, and get a durable stream of every mutation in the company for free?

First workstream: **`POST → Kafka → existing HTTP service → Kafka → original caller`, with idempotency + latency + failure semantics.**

---

## Architecture decisions (POC)

The decisions below fix the observable *behavior*. The *how* belongs to each component's owner.

**D1 — Stack.** Go, a single module, two binaries (`gateway`, `bridge`). Real Kafka locally (docker compose) and in tests (Testcontainers). No infrastructure mocks.

**D2 — Invisible Kafka.** The demo services (A, B) import nothing from Kafka and need no proprietary header to work. If B has to change for this to work, the POC has failed.

**D3 — Side effect at most once by default.** For a given `requestId`, the bridge calls B only once. If a crash leaves the outcome unknown (B may have executed, no response recorded), the system explicitly answers "outcome unknown" instead of silently replaying. Exception: methods idempotent by HTTP contract (PUT, DELETE) or an operation declared `x-conduktor-retry-safe: true` may be replayed. A silent double effect is the worst possible result.

**D4 — Timeout ≠ cancellation.** When the client deadline expires, the gateway answers 504 with the `requestId`. The command may still execute. Retrying with the same `Idempotency-Key` (same caller, same operation) returns the original outcome as soon as it exists, without re-executing B. The same key with a different body is an error (422), not a new execution.

**D5 — Identity.** No caller secret (Authorization, cookies) enters Kafka. The gateway produces a signed internal identity; the bridge rejects any unsigned or tampered command.

**D6 — The response returns to the right connection.** The design must stay correct with several gateway instances behind a load balancer.

**D7 — Command, result and event stay three separate streams.** The result (Succeeded/Failed) is produced automatically for every processed command. A business event exists only if an `x-conduktor-event` mapping declares it and the condition matches.

**D8 — GET does not touch Kafka.**

## Success criteria (verified by running, not by reading)

1. `POST /orders` via gateway → B → caller receives the same status, body and meaningful headers as a direct call.
2. Bridge crash between the call to B and publishing the response: no double effect on B; the caller gets either the real outcome or an explicit unknown outcome.
3. Client timeout → 504 + requestId; retry with the same `Idempotency-Key` → original outcome, B executed only once.
4. No plaintext `Authorization` in any topic; a tampered identity is rejected.
5. A GET writes nothing to Kafka.
6. `201` on `createOrder` → `OrderCreated` in `orders.events` according to the mapping; `4xx` → `Failed` result, no business event.
7. An audit consumer reads the mutation stream without any change to A or B.
8. P50/P95/P99 latency measured, gateway vs direct call, real numbers published with their measurement conditions.

## Trade-offs (after foundations)

**D9 — The Result is born in the bridge**, atomically with the Response. Event derivation is a function of Results, never of Responses. Exact `Idempotency-Key` replays emit only a `Response` (no second `Result`), preventing duplicate business events on caller retries.

**D10 — Everything leaving the bridge is signed.** Responses and Results carry a bridge signature; gateway, deriver and audit reject anything not authentic (`audit` still emits rejected records tagged `authentic: false` as forensic evidence). Origin: the verifier injected a forged Result that became an `OrderCreated`, and a forged Response that reached the caller. A backbone whose events can be fabricated by anyone who can write to a topic is worthless.

**D11 — One reply topic per gateway instance** (`http.responses.<instance>`) instead of a shared `http.responses`. Satisfies D6 without losing in-flight responses on rebalance; requires stable instance IDs.

**D12 — Secrets to strip come from the contract, not from a guessed list.** OpenAPI `securitySchemes` (apiKey in header, query, cookie) declare each service's secret names; the gateway strips them on top of the standard list. Origin: `X-Auth-Token` and `?access_token=` were leaking into Kafka.

**D13 — An unknown outcome never produces a business event**, even if B may have executed. The event stream can therefore be incomplete relative to B's state; it is never wrong. The `OutcomeUnknown` Result stays visible for reconciliation.

**D14 — The identity of the dedup state is verified, never assumed.** Partition count, topic IDs, retention policy, durability (RF, min.insync.replicas, unclean election) and the authenticity of every record are part of the state. Any mismatch makes the service refuse to serve, with the reset procedure in the message. An error where the broker does not answer is retried; a broker answer that proves a mismatch is fatal. A fresh memory never executes a command older than itself (502 `outcome_unknown`, key reserved). If history is incomplete, "blind" mode until the end of the window. Origin: five double-charge paths reproduced by the verifier, all through operator action.

**D15 — One topic, one creator: its producer.** The gateway creates `http.requests.<svc>` and its reply topic (plus `http.results.<svc>` when any operation of `<svc>` uses `observe` mode). The bridge creates results, state and layout, with the partition count read from the command topic. The deriver creates events, event-failures and event-dedup.

**D16 — Progressive delivery modes (`observe`, `sync`, `async`) preserve D10 authenticity.** Operations (or whole services via `x-conduktor-mode` / `HOK_DEFAULT_MODE`) can start in `observe` mode (direct HTTP proxy to B with zero Kafka availability coupling) or `async` mode (`202 Accepted` after `acks=all` command commit, status queryable at `GET /_hok/requests/{requestId}`). In `observe` mode, the gateway never signs `result.v1`; it signs `observed-result.v1` under `http-over-kafka/observed-result/v1`, which `deriver` accepts *only* when verified against `HOK_TRUSTED_GATEWAY_KEYS` *and* the operation declares `observe` mode.

**D17 — Per-service key isolation and enterprise auth.** Both `HOK_TRUSTED_BRIDGE_KEYS` and `HOK_TRUSTED_GATEWAY_KEYS` support `<service>@<kid>:<pub>` scoping so a key scoped to service X cannot sign `Result`, `Response`, `Command`, or `ObservedResult` records for service Y. Caller authentication supports standard enterprise OIDC/JWKS (`RS256`/`ES256`/`EdDSA`), trusted service-mesh headers, and dev/PoC anonymous evaluation; Kafka clients support TLS/mTLS and SASL (`PLAIN`, `SCRAM`, `OAUTHBEARER`/OIDC).

**D18 — Compressed dedup state and build-time contract generation.** State entries > 512 bytes in `http.bridge-state.<svc>` are zstd-compressed on wire (signed over exact compressed bytes) and kept compressed until an idempotent replay occurs. `hok suggest` proposes `x-conduktor-event` mappings at build time (always gated by `apispec.Load`), and `hok asyncapi` / `hok schemas` derive typed JSON Schemas and AsyncAPI 3.0 contracts from OpenAPI 3.0/3.1 specs.

**D19 — Pure-Go disk-backed dedup store and signed incremental checkpointing.** When `HOK_STATE_DIR` is configured on `bridge`, cold response payloads (`ResponseBytes`) are appended to a local pure-Go (`CGO_ENABLED=0`) segment file (`responses.dat`) and evicted from the Go heap (`ReadAt` on rare idempotent replays), keeping steady-state RAM `O(key metadata)`. On open, batch commit, and periodic compaction, Ed25519-signed `snapshot.dat` and chained `wal.dat` frames (binding topic/layout UUIDs, partition, `lastStateOffset`, `#ops`, and cumulative `responses.dat` SHA-256 digests) are persisted atomically so rebalances and restarts replay only the Kafka changelog tail `(lastStateOffset + 1)..fence.Offset` instead of scanning the full compacted topic from offset 0. Any checksum, signature, or topic-identity mismatch fails safe to a clean Kafka rebuild.

**D20 — Opt-in materialized `GET` read models (`x-conduktor-read-model`).** Selected `GET`/`HEAD` operations can project a Kafka topic (bound to its Kafka `TopicID`, invalidating and rebuilding automatically on topic deletion/recreation) in `read_committed` isolation into an isolated per-policy (`topic`, `merge`, `tombstoneOn`) key-value view supporting single-entity lookups (`key` / `keyFrom`), filtered/sorted/paginated collections (`collection: true` with optional `?limit=`, `?offset=`, `?sort=[-]field`, and top-level `?field=value` filters), `merge: shallow` partial updates, null and `tombstoneOn` deletions, `ETag` / `304 Not Modified` (including weak `If-None-Match`), `X-Projection-*` headers, `maxLag`, and explicit `onUnavailable` (`fail` / `503` | `passthrough`) and `onMiss` (`404` | `passthrough`) policies. Services whose operations are exclusively `async` and/or `x-conduktor-read-model` with non-passthrough fallbacks require no `-upstream` URL.

**D21 — Replicated `async` status, strict execution expiry, and safe `observe → sync` cutover.** `async` mode (`202 Accepted`) replicates signed `accepted` and `completed` outcomes (including replay completions that emit no `Result`) into `http.async-status` (`cleanup.policy=compact,delete`, 24h retention, with bounded on-demand Kafka fallback if local LRU capacity is ever exceeded) so `GET /_hok/requests/{requestId}` works across any gateway replica and survives gateway restarts (distinct from the command `expiresAt` execution cutoff, which `bridge` re-verifies immediately before every HTTP attempt). During both cold genesis bootstrap and warm per-operation `observe → sync`/`async` transitions (tracked via `#ops`), `bridge` scans authentic `observed-result.v1` records in `http.results.<svc>` to seed 24h `Idempotency-Key` outcomes, preventing double execution across cutovers (operators should let `deriver` drain `http.results.<svc>` under `observe` before switching `deriver`'s contract mode).

**D22 — Vendor-neutral runtime with build-time GitOps ecosystem projection.** Runtime binaries (`gateway`, `bridge`, `deriver`, `audit`) remain 100% vendor-neutral Apache Kafka clients. Ecosystem governance manifests for Conduktor Console (`Application`, `ApplicationInstance`, `Topic`) and Conduktor Gateway Protect (`DataQualityPlugin` JSON Schema enforcement using `anyOf` unions across multi-event topics, and username- or `-mask-vcluster`-scoped `FieldLevelDataMaskingPlugin` PII masking across nested and polymorphic schemas) are generated deterministically at build time via `hok conduktor`.

**D23 — Post-execution 1 MiB TX 2 safety guard, bounded indexed CQRS & live SSE.** Because an upstream service has *already executed* when `bridge` enters TX 2, failing TX 2 on Kafka's default `max.message.bytes=1048588` (`MESSAGE_TOO_LARGE`) would strand the partition in an infinite retry or false `OutcomeUnknown`. `bridge` therefore budgets response/result envelopes under the 1 MiB wire budget and, if a post-execution record or compressed state entry still exceeds the broker ceiling, degrades the oversized payload to a signed `502 FaultUpstreamBadResponse` (`ResponseBodyTruncated` / `X-Hok-Body-Truncated: true`) while preserving the 24h idempotency reservation so the upstream is never re-executed. On the read side, `x-conduktor-read-model` enforces `O(1)` bounded LRU eviction (`maxEntities`, `maxBytes`), `O(1)` secondary hash indexes (`indexFields`) for filtered collections, and live Server-Sent Events (`sse: true` + `Accept: text/event-stream`).

**D24 — Pure-Go JSON Schema, Apache Avro, Protobuf (`proto3`) & Confluent Wire Format.** `x-conduktor-event` (`format: json | avro | protobuf`) and `HOK_EVENT_FORMAT` derive deterministic Avro `.avsc` and `proto3` contracts from OpenAPI schemas, register them in Confluent-compatible Schema Registries (`AVRO`, `PROTOBUF`, `JSON`), and encode binary payloads using pure-Go (`CGO_ENABLED=0`) encoders framed with Confluent's 5-byte magic prefix (`0x00 + 4-byte big-endian schemaId`). Live contract hot-reload swaps Schema Registry bindings atomically in `deriver`, and `x-conduktor-read-model` strips Confluent wire framing transparently on JSON topics.

**D25 — 3-tier governance (`x-conduktor-policy`), fragile upstream protection, AI `On-Behalf-Of` lineage & Day-2 DLQ replay.** Policies merge deterministically across global `HOK_POLICY_*` defaults, OpenAPI root `x-conduktor-policy`, and operation `x-conduktor-policy`. At the gateway, `allowedCallers`, `requireIdempotencyKey`, and per-caller token-bucket `callerRateLimitRPS` (`429 Retry-After`) stop runaway callers or AI agent retry loops before Kafka, while RFC 8693 JWT `act.sub` / `X-Delegating-Subject` and `X-Agent-Session-Id` are bound into Ed25519-signed `Caller` envelopes (`delegatedBy`, `agentSession`). At the bridge, `upstreamRateLimitRPS`, dynamic `maxInflight`, `circuitBreaker` (fail-fast `< 2 ms` for `ModeSync`; timed partition pause for pure `ModeAsync`), and exponential `asyncRetry` shield fragile ERPs and route exhausted async commands transactionally to signed `http.dlq.<svc>` topics. `hok dlq list | inspect | replay` provides signature-verified inspection and transactional idempotent replay (`http.event-dedup.<svc>`) across both `http.event-failures.<svc>` and `http.dlq.<svc>`.

**D26 — Native inbound HMAC webhooks & signed `async` completion callbacks.** Operations declaring `x-conduktor-webhook` (`stripe`, `github`, `shopify`, `slack`, or generic `hmac-sha256`) verify constant-time HMAC-SHA256 signatures over raw body bytes with replay-window enforcement, comma-separated secret rotation, MAC header stripping before Kafka, and provider-native `Idempotency-Key` auto-extraction (`Stripe-Event-Id`, `X-GitHub-Delivery`, `X-Shopify-Webhook-Id`, `X-Slack-Request-Timestamp` + body digest). Completed `ModeAsync` requests optionally push Ed25519/HMAC-signed HTTP completion webhooks (`x-conduktor-callback` or `X-Callback-Url` constrained by `HOK_CALLBACK_ALLOWLIST`).

**D27 — Live-reloading Zero-Trust TLS/mTLS & multi-namespace `BridgedService` isolation.** Inbound gateway HTTPS/mTLS (`HOK_TLS_*`) and outbound bridge/gateway upstream HTTPS/mTLS (`HOK_UPSTREAM_TLS_*`) watch mounted X.509 keypairs and CA bundles and reload atomically on Kubernetes Secret rotation with zero dropped connections. When `hok-operator` watches multiple application namespaces (`ClusterRole` + `HOK_WATCH_NAMESPACES`), managed `bridge` and `deriver` workloads remain isolated inside the platform namespace (preserving D10 private signing key isolation), automatically qualifying cross-namespace Kubernetes Service DNS (`http://<svc>.<ns>.svc:<port>`) and garbage-collecting orphaned workloads on remote CR deletion.

## Known limits (current state)

- In `sync` and `async` modes, the no-double-effect guarantee across retries assumes an `Idempotency-Key` and holds within the retention window (24 h by default). A retry without a key after a `504` is a new request (D4).
- OpenAPI enforcement at runtime validates routes, HTTP methods, declared `securitySchemes` secret stripping, and wire envelope constraints (`1 MiB` max transported body); full JSON Schema validation of arbitrary HTTP request bodies is delegated to upstream services (and downstream event JSON Schema guardrails via `hok schemas` / `hok conduktor`).
- Secret removal covers caller headers and query parameters (standard credentials plus all OpenAPI `securitySchemes`); upstream `Set-Cookie` response headers and arbitrary JSON body fields are not automatically redacted in `http.results.<svc>`.
- In `observe` mode, HTTP calls bypass the Kafka write-ahead log by design: if Kafka is down or the async queue overflows, HTTP calls still succeed and `hok_gateway_observed_dropped_total` increments.
- Blind mode: after a history purge followed by a state reset in `sync`/`async` mode, keyed commands with an unseen key get `outcome_unknown` until the 24 h window passes.
- Anyone who can write to internal topics can trigger fail-closed refusal on state tampering; Ed25519 signatures detect tampering, Kafka ACLs prevent it.
- Not supported on `sync`/`async` transported mutation bodies: WebSocket, streaming request bodies > 1 MiB, multipart (Server-Sent Events are supported on `x-conduktor-read-model` `GET` endpoints via `sse: true`).
