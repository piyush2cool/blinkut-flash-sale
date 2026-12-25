# Event contracts

The machine-readable JSON Schema for all event variants is in
[`events.schema.json`](events.schema.json).

The broker is Redpanda using the Kafka protocol. All records use topic
`blinkut.events.v1`, UTF-8 JSON, and a Kafka key of `store_id:product_id`.
Inventory state changes increment a database-owned per-store/product sequence
inside the same transaction that changes stock and appends the outbox row.
Each publisher sends rows in creation order; consumers must still deduplicate
by `event_id`. Kafka retains ordered records for each partition key. Configure
enough partitions for traffic and never change the key strategy without a
versioned migration.

## Shared envelope

```json
{
  "schema_version": 1,
  "event_id": "uuid",
  "event_type": "InventoryChanged",
  "occurred_at": "2026-12-24T14:31:00Z",
  "aggregate_type": "inventory",
  "aggregate_id": "store-12:product-7",
  "aggregate_sequence": 42,
  "partition_key": "store-12:product-7",
  "correlation_id": "request-or-saga-id",
  "payload": {}
}
```

| Event | Producer | Payload |
|---|---|---|
| `InventoryChanged` | Inventory | `store_id`, `product_id`, `stock`, `reserved`, `sold`, `available`, `updated_at`. This is a complete snapshot for read-model rebuilds. |
| `OrderCreated` | Checkout outbox | `order_id`, `reservation_id`, `store_id`, `product_id`, `quantity`, `user_id`. Triggers the mock payment provider. |
| `OrderConfirmed` | Checkout outbox | `order_id`, `reservation_id`. Emitted after payment succeeds and inventory confirmation succeeds. |
| `OrderCancelled` | Checkout outbox | `order_id`, `reason` (`PAYMENT_FAILED`, `PAYMENT_TIMEOUT`, or `RESERVATION_EXPIRED`). |
| `RefundRequested` | Checkout outbox | `order_id`, `reason`. Compensation signal for a late/authorized payment when inventory can no longer be confirmed. |

Example stock event payload:

```json
{
  "store_id": "store-12",
  "product_id": "product-7",
  "stock": 500,
  "reserved": 3,
  "sold": 9,
  "available": 488,
  "updated_at": "2026-12-24T14:31:00Z"
}
```

The outbox table is committed atomically with inventory/order changes. A
transaction-scoped PostgreSQL advisory lock permits a single active relay
across service replicas; it publishes rows in their global insertion sequence,
which preserves each product key's order. A relay may publish a duplicate if
the broker accepts a message but the database
transaction fails before `published_at` commits; consumers use
`consumer_inbox(consumer_name,event_id)` in the same transaction as their
projection/notification side effect. Redpanda retention and consumer offsets provide replay; to rebuild the catalog
projection from the beginning, truncate `catalog_products`, delete
`consumer_inbox` rows where `consumer_name = 'catalog'`, and start a new
consumer group (or reset the existing group's offsets to earliest). Unknown
`schema_version` values are logged and rejected without guessing.

The payment provider first persists a delayed `payment_jobs` row keyed by
`order_id`, then acknowledges `OrderCreated`. Workers claim jobs with
`FOR UPDATE SKIP LOCKED` leases and send signed callbacks concurrently.
Timeouts and 5xx/429 responses retry with bounded exponential backoff; jobs
that reach the attempt limit move to `DEAD`. An operator can replay one with
`POST /internal/payment-jobs/{orderId}/replay` on the payment-provider service.

## Kafka consumer DLQ

Spring Kafka configures a `DefaultErrorHandler` with a
`DeadLetterPublishingRecoverer` targeting `blinkut.events.v1.dlq` (same
partition count and partition index as `blinkut.events.v1`). Transient consumer
failures retry 3 times with a 200 ms fixed backoff; malformed JSON
(`JsonProcessingException`) and unsupported `schema_version` values
(`IllegalArgumentException`) route straight to the DLQ without retrying so a
poison pill cannot stall the partition.

Inspect or replay DLQ records with:

```bash
./evaluation/replay_dlq.sh list 50
./evaluation/replay_dlq.sh replay 50
```
