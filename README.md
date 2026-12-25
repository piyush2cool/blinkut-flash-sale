# Blinkut Flash Sale

Java 17 / Spring Boot implementation of the zero-oversell festival flash-sale
brief. It uses seven independently configured service roles, PostgreSQL, Redpanda
(Kafka API), and Redis. The gateway exposes the client contract; inventory
owns stock and TTL reservations; checkout runs the payment saga; catalog
builds a CQRS projection; payment-provider and notification are independent
event consumers; ops-mcp is a separate MCP endpoint.

## Run locally

Requirements: Docker Compose v2 and a terminal with `curl`. To run tests or
build outside Docker, install Java 17 and Maven 3.9+.

```powershell
Copy-Item .env.example .env
docker compose up --build -d
docker compose ps
```

Copying the supplied `.env.example` turns on `EVAL_ENABLED` for the test hooks;
without that environment setting the Compose default is disabled.
For any shared/public deployment, set strong, unique values for
`DATABASE_PASSWORD`, `SERVICE_AUTH_TOKEN`, `CLIENT_TOKEN_SECRET`, and
`GRAFANA_PASSWORD`. Set `PAYMENT_WEBHOOK_SECRET` to the required deployment
secret. Turn `EVAL_ENABLED=false` after evaluation. The `.env` file is local
configuration and must not be committed.

The API is at `http://localhost:8080`; Prometheus is at
`http://localhost:9090`; Grafana is at `http://localhost:3000`; the MCP endpoint
is `http://localhost:8086/mcp`. Internal service ports are not published.

## API smoke flow

The following PowerShell sequence seeds one item, reserves it, starts checkout,
and polls the order until the signed delayed payment webhook confirms it:

```powershell
$seed = Invoke-RestMethod -Method Post -Uri http://localhost:8080/api/eval/setup `
  -ContentType 'application/json' `
  -Body '{"store_id":"store-1","product_id":"flash-1","stock":1,"users":1}'
$headers = @{ Authorization = "Bearer $($seed.users[0].token)" }
$reservation = Invoke-RestMethod -Method Post -Uri http://localhost:8080/api/cart/reserve `
  -Headers $headers -ContentType 'application/json' `
  -Body '{"store_id":"store-1","product_id":"flash-1","qty":1}'
$checkoutHeaders = $headers.Clone()
$checkoutHeaders['Idempotency-Key'] = 'demo-order-1'
$order = Invoke-RestMethod -Method Post -Uri http://localhost:8080/api/checkout `
  -Headers $checkoutHeaders -ContentType 'application/json' `
  -Body (@{ reservation_id = $reservation.reservation_id } | ConvertTo-Json)
Start-Sleep -Seconds 3
Invoke-RestMethod -Uri "http://localhost:8080/api/orders/$($order.id)" -Headers $headers
```

The test contract is unchanged:

- `POST /api/eval/setup` accepts `store_id`, `product_id`, `stock`, and `users`,
  returning `users: [{id, token}]`.
- `POST /api/cart/reserve` accepts `store_id`, `product_id`, `qty`, returning
  `reservation_id`; sold-out returns `409`, and waiting-room shedding returns
  `429` with `Retry-After`.
- `POST /api/checkout` requires `Idempotency-Key`; it returns `id` and `status`.
- `GET /api/orders/{id}` reports `CONFIRMED` after a successful payment.
- `POST /api/payments/webhook` validates
  `X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`.

The hook can reset the selected store/product inventory, and must only be
enabled in isolated test deployments. Test-user tokens are signed and expire
after 24 hours. Every other client route requires a bearer token. Service-to-
service requests require the shared `X-Service-Token`.

### Test logins

There are no fixed username/password accounts. With `EVAL_ENABLED=true`, the
setup hook creates the requested test users and returns signed bearer tokens.
The smoke flow above obtains a token for `user-1` from that response; request
additional users with a larger `users` value. Tokens expire after 24 hours.
Treat returned tokens as credentials and do not use the setup hook in a shared
or public environment.

## Consistency, saga, and recovery

Inventory is authoritative in PostgreSQL. A reservation transaction locks the
store/product row with `SELECT ... FOR UPDATE`, checks
`stock - reserved - sold`, inserts the TTL reservation, updates reserved
quantity, and writes an outbox event before commit. The database check
`reserved + sold <= stock` is a second invariant guard. Confirm/release/expiry
lock the reservation and are idempotent. Concurrent reservations serialize
only for the same store/product, not globally.

Checkout stores an idempotency key scoped to the authenticated user and
reservation. The order enters `PENDING_PAYMENT`; `OrderCreated` is written to
the transactional outbox. The mock provider consumes that event, waits, then
posts a raw-body HMAC-signed `PAID` or `FAILED` callback. Success confirms
inventory before setting the order to `CONFIRMED`. Failure or timeout releases
inventory and cancels. A late successful callback emits `RefundRequested`
instead of re-confirming stock. The provider persists delayed payment jobs,
then dispatches callbacks concurrently with leases and bounded retries. A
stable outcome and event ID per order make Kafka redelivery idempotent.

The outbox relay waits for earlier unpublished records with the same partition
key, publishes with Kafka acknowledgements, then marks each row published.
Duplicates after a crash are expected; catalog and notification use a
transactional inbox key to make their effects idempotent. Inventory events
contain a complete per-product snapshot and increasing sequence, so a new
catalog consumer group can replay the retained Kafka log into a fresh
projection. The catalog reads PostgreSQL's projection, uses a short Redis
cache, and invalidates it on stock events. It may lag the source of truth
briefly; checkout always rechecks inventory.

The payment worker's `DEAD` jobs are a small durable dead-letter queue. An
operator can replay one with
`POST http://payment-provider:8080/internal/payment-jobs/{orderId}/replay`
from the private Compose network using `X-Service-Token`.

Kafka consumers (`catalog-service`, `notification-worker`, `payment-provider`)
also route exhausted or poison-pill records (malformed JSON, unknown
`schema_version`) to `blinkut.events.v1.dlq` via Spring Kafka's
`DeadLetterPublishingRecoverer`. Inspect or replay them with:

```bash
./evaluation/replay_dlq.sh list 50
./evaluation/replay_dlq.sh replay 50
```

## Bonus features & chaos test

- **Nearest-store fulfilment:** `GET /api/stores/{storeId}/products/{productId}/nearest?qty=1`
  ranks in-stock dark stores from the catalog projection by Haversine distance
  using `stores` coordinates (pre-seeded for `store-1`..`store-5`), falling back
  to highest available stock when coordinates are absent.
- **Restock suggestions from sales velocity:** `GET /api/stores/{storeId}/restock-suggestions?window_minutes=60&target_hours=4`
  computes confirmed-order velocity, estimated stockout time, suggested restock
  quantity, and urgency (`CRITICAL`, `WARNING`, `HEALTHY`, `NO_DEMAND`).
- **Kubernetes / Helm manifests:** [charts/blinkut-flash-sale](charts/blinkut-flash-sale/Chart.yaml)
  provides `Deployment`, `Service`, `ConfigMap`, `Secret`, optional `Ingress`,
  and `HorizontalPodAutoscaler` templates for the stateless roles.
- **Chaos test (G1):** run `./evaluation/chaos_test.sh` against a live Compose
  stack with `EVAL_ENABLED=true`. It kills `catalog-service` mid-flow, reserves
  and checks out while it is down, checks `reserved + sold <= stock`, restarts
  `catalog-service`, and waits for the catalog projection to catch up.

The Redis admission script applies a per-product rate budget and maintains a
bounded FIFO waiting list. A client asked to wait receives `429` and
`Retry-After: 1`; retrying with the same authenticated user preserves its
queue position. Redis failures are surfaced rather than silently bypassing
admission. Gateway routes have a 2-second connect and 5-second response
timeout.

## Contracts and operations

- [Architecture](ARCHITECTURE.md) includes the service diagram, data model,
  consistency model, and design trade-offs.
- [OpenAPI](docs/openapi.yaml) documents client APIs and hook gating.
- [Event schemas](docs/events.md) document envelope, keys, payloads, ordering,
  outbox behavior, deduplication, and replay.
- Spring Actuator exports HTTP request count/duration/error metrics in
  Prometheus format. The provisioned Grafana dashboard has request rate, p95,
  5xx error ratio, and waiting-room rejection panels.
- Logs are JSON with service, level, timestamp, and correlation ID. The
  `ops-mcp` service exposes MCP `initialize`, `tools/list`, and `tools/call`
  at `/mcp`, authenticated by `X-Service-Token`. Its
  `analyze_checkout_spike` tool joins recorded 5xx/429 incident signatures to
  Prometheus metrics for a requested time window and explicitly distinguishes
  correlation from causation.

Try the MCP tool:

```powershell
$headers = @{ 'Content-Type' = 'application/json'; 'X-Service-Token' = 'local-service-token-change-me' }
$body = '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"analyze_checkout_spike","arguments":{"at":"2026-12-24T20:03:00Z","lookback_minutes":10}}}'
Invoke-RestMethod -Method Post -Uri http://localhost:8086/mcp -Headers $headers -Body $body
```

The ops tool only reports evidence still present in the incident table and
Prometheus retention window. It does not invent an explanation when evidence
is missing.

## Load and verification

Run the concurrent reserve test against the Compose stack or a deployment
with the evaluation hook enabled. Install k6, then:

```powershell
k6 run -e BASE_URL=http://localhost:8080 -e STOCK=50000 `
  -e TARGET_RPS=3000 -e DURATION=30s load/k6_flash_sale.js
```

k6 reports actual request rate, p95 latency, error rate, successful
reservations, and `oversell_count`. It also checks the persisted invariant
`reserved + sold <= stock` after the spike. The generated `load/summary.json`
is run-specific evidence; no benchmark numbers are claimed until it has been
run against the target deployment. The local Compose stack is a development
baseline, not a production capacity guarantee.

Run Java tests from this directory:

```powershell
mvn test
```

The in-process suite verifies signed client tokens and exact-body HMAC
behavior. Use the k6/PostgreSQL test for real row-lock concurrency; an
in-memory mock is not a substitute for that database race.

## Feature status

| Area | Status |
|---|---|
| Core API, inventory reservations, checkout/payment saga | Implemented; 24 automated tests pass and local reserve-to-confirm smoke flow passes |
| Event outbox/inbox, catalog projection, DLQ and replay | Implemented; local Redpanda is healthy and both required topics are created |
| MCP operations tool, Prometheus and Grafana | Implemented; MCP `tools/list` returns `analyze_checkout_spike`, Prometheus and Grafana health endpoints respond |
| Docker Compose local environment | All application and infrastructure services start healthy locally |
| Helm deployment templates | Present; OCI deployment and cloud-specific configuration not yet performed |
| Public live URL / incognito access | Not deployed or verified |
| Load and chaos evaluation | Scripts are present; run against a healthy stack before reporting results |

## AI usage log

- 2026-12-24: AI assistance reviewed repository readiness, corrected the
  Redpanda Compose health check and repeatable topic initialization, fixed
  PostgreSQL timestamp parameter binding found during the end-to-end smoke
  flow, updated the generated test-token example, and added architecture and
  status documentation. Automated test and local runtime checks are reported
  separately; AI review is not a substitute for deployment or load-test
  evidence.

## Walkthrough notes

- **Consistency model:** Strong consistency for writes (`inventory` and `orders`)
  in PostgreSQL via row locks (`FOR UPDATE`) and `CHECK (reserved + sold <= stock)`;
  eventual consistency for the CQRS catalog projection and notifications via
  outbox + Redpanda + Redis cache invalidation (checkout always re-validates
  against inventory).
- **Hardest race hit:** Two subtle races mattered most: (1) in the Redis
  waiting-room Lua script, admitting only `rank == 0` while incrementing the
  rate counter on rejected retries caused head-of-line stalling when one user
  dropped off — fixed by admitting any `rank < remaining` and incrementing only
  on admission; (2) holding a batch DB transaction open across sequential HTTP
  reservation releases in `cancelTimedOutOrders` — fixed by releasing outside
  the DB lock and committing each cancellation in its own short transaction.
- **Why Redpanda (Kafka API):** Partitioning by `store_id:product_id` gives
  strict per-product ordering, durable retention for full CQRS replay, consumer
  groups for independent read/notification/payment workers, and a single lightweight
  binary without ZooKeeper for Compose and cloud VMs.
- **What breaks first at 10x:** The first constraints are expected to be
  database connections and hot-row contention for a single product, then broker
  partition throughput and Redis admission operations. Scale stateless
  gateway/catalog/consumer instances (see the Helm HPAs), partition the broker
  by `store_id:product_id`, keep a single writer per stock key, and size
  PostgreSQL connections and IOPS from measured load. A single hot product cannot
  be made linearly scalable by adding API replicas; it needs key-level
  serialization or an escrow/sharded inventory model with bounded stock leases.
  Do not shard the source of truth without preserving an enforceable global
  stock cap.
