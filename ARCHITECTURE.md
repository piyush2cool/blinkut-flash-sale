# Architecture

## Service and event flow

```mermaid
flowchart LR
    Client --> Gateway[API Gateway]
    Gateway --> Inventory[Inventory service]
    Gateway --> Checkout[Checkout service]
    Gateway --> Catalog[Catalog service]
    Inventory -->|transaction + outbox| DB[(PostgreSQL)]
    Checkout -->|orders + outbox| DB
    DB -->|outbox relay| Kafka[(Redpanda / Kafka API)]
    Kafka --> CatalogWorker[Catalog consumer]
    Kafka --> Payment[Payment provider worker]
    Kafka --> Notification[Notification worker]
    CatalogWorker -->|projection + inbox| DB
    CatalogWorker --> Cache[(Redis catalog cache)]
    Gateway --> Cache
    Payment -->|signed callback| Checkout
    Checkout -->|confirm or release| Inventory
    Ops[Ops MCP service] --> DB
    Ops --> Prometheus
    Prometheus --> Grafana
```

The gateway exposes the client API and delegates to independently configured
service roles. Inventory owns stock and reservations. Checkout owns orders and
the payment saga. Catalog consumes inventory snapshots into a read projection.
Payment and notification process events independently. The ops role provides
the MCP operations tool. Roles use the same application image but run as
separate processes.

## Data model

The authoritative schema is maintained by Flyway in
`src/main/resources/db/migration`.
The diagram includes logical associations; only the declared SQL constraints
and indexes are enforced as relational constraints.

```mermaid
erDiagram
    INVENTORY ||--o{ RESERVATIONS : holds
    RESERVATIONS ||--o| ORDERS : checks_out_as
    OUTBOX }o--|| INVENTORY : records_events_for
    CONSUMER_INBOX }o--|| OUTBOX : deduplicates
    CATALOG_PRODUCTS }o--|| INVENTORY : projects
    ORDERS ||--o| PAYMENT_WEBHOOKS : receives
    ORDERS ||--o| PAYMENT_JOBS : schedules

    INVENTORY {
        string store_id PK
        string product_id PK
        bigint stock
        bigint reserved
        bigint sold
        bigint event_sequence
    }
    RESERVATIONS {
        uuid id PK
        string store_id
        string product_id
        string user_id
        bigint quantity
        string status
        timestamp expires_at
    }
    ORDERS {
        uuid id PK
        uuid reservation_id UK
        string user_id
        string idempotency_key
        string status
        timestamp payment_deadline
    }
    OUTBOX {
        uuid id PK
        string event_type
        string partition_key
        bigint aggregate_sequence
        timestamp published_at
    }
    CONSUMER_INBOX {
        string consumer_name PK
        uuid event_id PK
    }
    CATALOG_PRODUCTS {
        string store_id PK
        string product_id PK
        bigint available
        bigint event_sequence
    }
    PAYMENT_WEBHOOKS {
        uuid event_id PK
        uuid order_id
    }
    PAYMENT_JOBS {
        uuid order_id PK
        uuid payment_event_id
        string status
        timestamp available_at
    }
```

`stores` metadata is added in a later migration and supports the nearest-store
catalog feature. The core stock invariant is enforced by both row-locked
inventory transactions and the database constraint `reserved + sold <= stock`.
Orders use a unique `(user_id, idempotency_key)` pair, while reservations are
uniquely associated with orders.

## Consistency, events, and recovery

- PostgreSQL is authoritative for stock, reservations, and orders. A reservation
  locks only its store/product inventory row, adjusts reserved quantity, and
  appends an outbox event in the same transaction.
- The outbox relay publishes to Redpanda keyed by store/product and marks rows
  published after broker acknowledgement. A crash can publish duplicates;
  consumer inbox keys make downstream effects idempotent.
- Catalog is an eventually consistent projection built from sequenced complete
  inventory snapshots. Redis caches the projection and is invalidated as events
  arrive. Checkout revalidates against authoritative inventory.
- Checkout is a saga: payment success confirms inventory; failure or timeout
  releases it. A late successful callback triggers a refund request instead of
  reclaiming released stock. Signed, timestamped webhook requests are verified
  against the raw request body.
- Exhausted or malformed Kafka records go to a dead-letter topic. Delayed
  payment work is persisted with leases and bounded retries; dead payment jobs
  can be replayed by an authenticated internal operator route.

## Trade-offs

- **Row locking instead of distributed stock leases:** this provides a clear,
  database-enforced no-oversell invariant and straightforward recovery, but a
  single very popular product becomes a hot row. More replicas do not remove
  that serialization point.
- **Outbox/inbox instead of cross-system transactions:** PostgreSQL and Kafka
  do not need a distributed transaction, at the cost of duplicate delivery and
  eventual propagation that consumers must handle idempotently.
- **Projection for catalog reads:** catalog queries avoid load on the
  transactional inventory path and support derived views, but can briefly lag.
  Reservation and checkout decisions never rely on the projection.
- **Shared application image with role selection:** separate Compose services
  have independent scaling and configuration without maintaining multiple
  binaries. They still share a release artifact and codebase.
- **Redis admission and cache:** Redis supports fast bounded waiting-room
  admission and disposable catalog caching. Admission errors are surfaced
  rather than silently bypassing throttling; PostgreSQL remains the source of
  truth.
- **Development Compose versus OCI:** Compose runs local dependencies and
  monitoring together for reproducible evaluation. It is not a production
  deployment specification; OCI networking, secrets, persistence, capacity,
  ingress/TLS, and operational policies remain deployment work.

## Deployment status

The repository includes Docker Compose and Helm resources. OCI has not yet been
deployed or validated. Before deployment, configure strong unique secrets,
disable evaluation hooks unless the evaluation requires them, provision
persistent database/broker storage, and verify health, ingress, monitoring,
backup, and recovery behavior in the target OCI environment.
