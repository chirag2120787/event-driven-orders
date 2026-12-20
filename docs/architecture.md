# Architecture

This document describes the system with the [C4 model](https://c4model.com) (levels 1 and 2) and
walks through the order saga at runtime. The reasoning behind the main choices is in the
[ADRs](adr/README.md).

## System context (C4 level 1)

```mermaid
flowchart TB
    customer["<b>Customer / client app</b><br/>[Person]<br/>Places orders and checks their status"]
    ops["<b>Operator / SRE</b><br/>[Person]<br/>Watches dashboards, re-drives dead letters"]

    system["<b>Event-Driven Orders</b><br/>[Software System]<br/>Accepts orders and settles them<br/>through an asynchronous payment saga"]

    psp["<b>Payment provider</b><br/>[External System]<br/>Charges customers<br/>(simulated in this repository)"]
    obs["<b>Observability backend</b><br/>[External System]<br/>Traces and metrics via OTLP<br/>(Grafana LGTM locally)"]

    customer -- "Places / queries orders<br/>[HTTPS, JSON]" --> system
    system -- "Charges orders<br/>[idempotency key = order id]" --> psp
    system -- "Exports traces and metrics<br/>[OTLP/HTTP]" --> obs
    ops -- "Investigates<br/>[Grafana]" --> obs

    classDef person fill:#08427b,stroke:#052e56,color:#fff
    classDef system fill:#1168bd,stroke:#0b4884,color:#fff
    classDef external fill:#999,stroke:#6b6b6b,color:#fff
    class customer,ops person
    class system system
    class psp,obs external
```

## Containers (C4 level 2)

```mermaid
flowchart LR
    customer["<b>Customer</b><br/>[Person]"]

    subgraph system["Event-Driven Orders"]
        direction LR
        order["<b>order-service</b><br/>[Spring Boot 3, Java 21]<br/>Order REST API, order saga state,<br/>outbox relay"]
        orderdb[("<b>orders DB</b><br/>[PostgreSQL]<br/>orders, outbox_messages,<br/>processed_messages")]
        kafka{{"<b>Kafka</b><br/>[KRaft]<br/>order-events, payment-events,<br/>*.DLT — keyed by order id"}}
        payment["<b>payment-service</b><br/>[Spring Boot 3, Java 21]<br/>Charges orders, outbox relay"]
        paymentdb[("<b>payments DB</b><br/>[PostgreSQL]<br/>payments, outbox_messages,<br/>processed_messages")]
    end

    psp["<b>Payment provider</b><br/>[External System]"]
    lgtm["<b>Grafana LGTM</b><br/>[Tempo, Mimir, Loki]"]

    customer -- "POST/GET /api/orders<br/>[HTTPS, JSON]" --> order
    order -- "Reads/writes<br/>[JDBC]" --> orderdb
    order -- "Publishes OrderCreated<br/>consumes Payment*" --> kafka
    payment -- "Consumes OrderCreated<br/>publishes Payment*" --> kafka
    payment -- "Reads/writes<br/>[JDBC]" --> paymentdb
    payment -- "Charges" --> psp
    order -. "OTLP" .-> lgtm
    payment -. "OTLP" .-> lgtm

    classDef person fill:#08427b,stroke:#052e56,color:#fff
    classDef container fill:#438dd5,stroke:#2e6295,color:#fff
    classDef store fill:#438dd5,stroke:#2e6295,color:#fff
    classDef external fill:#999,stroke:#6b6b6b,color:#fff
    class customer person
    class order,payment container
    class orderdb,paymentdb,kafka store
    class psp,lgtm external
```

### Modules

| Module            | Kind             | Responsibility                                                                                   |
|-------------------|------------------|--------------------------------------------------------------------------------------------------|
| `event-contracts` | library          | Topic names, record headers and event payload records — the published language between services. |
| `messaging`       | library          | Transactional outbox + relay, idempotency guard, retry/DLT error handler, trace propagation. Spring Boot auto-configuration; test fixtures with Testcontainers. |
| `order-service`   | Spring Boot app  | `api` (REST), `application` (use cases), `domain` (Order aggregate), `messaging` (listener, topics). |
| `payment-service` | Spring Boot app  | `application`, `domain` (Payment), `gateway` (payment provider port + simulator), `messaging`.   |

Services share code only through these two libraries. They never share a database or call each
other synchronously.

## Order state machine

```mermaid
stateDiagram-v2
    [*] --> PENDING: POST /api/orders
    PENDING --> PAID: PaymentCompleted
    PENDING --> CANCELLED: PaymentFailed (compensation)
    PAID --> [*]
    CANCELLED --> [*]
```

Any other transition (e.g. `PaymentCompleted` for a `CANCELLED` order) is rejected by the domain
model; the event goes to the dead-letter topic and the order is left untouched.

## Happy path

```mermaid
sequenceDiagram
    autonumber
    actor C as Client
    participant O as order-service
    participant ODB as orders DB
    participant K as Kafka
    participant P as payment-service
    participant PDB as payments DB

    C->>O: POST /api/orders {customerId, amount, currency}
    activate O
    O->>ODB: BEGIN, INSERT order (PENDING), INSERT outbox (OrderCreated), COMMIT
    O-->>C: 202 Accepted, Location: /api/orders/{id}, status PENDING
    deactivate O

    loop every 500 ms (OutboxRelay)
        O->>ODB: SELECT … FOR UPDATE SKIP LOCKED
        O->>K: OrderCreated (key = orderId, headers message-id, event-type, traceparent)
        K-->>O: ack (acks=all)
        O->>ODB: UPDATE outbox SET published_at = now()
    end

    K->>P: OrderCreated
    activate P
    P->>PDB: BEGIN, INSERT processed_messages ON CONFLICT DO NOTHING → 1 row
    P->>P: charge via PaymentGateway (approved)
    P->>PDB: INSERT payment (COMPLETED), INSERT outbox (PaymentCompleted), COMMIT
    deactivate P
    P->>K: PaymentCompleted (outbox relay, key = orderId)

    K->>O: PaymentCompleted
    activate O
    O->>ODB: BEGIN, INSERT processed_messages → 1 row, UPDATE order SET status = PAID, COMMIT
    deactivate O

    C->>O: GET /api/orders/{id}
    O-->>C: 200 OK, status PAID
```

## Failure paths

### Payment declined — compensation

```mermaid
sequenceDiagram
    autonumber
    participant O as order-service
    participant K as Kafka
    participant P as payment-service

    O->>K: OrderCreated (amount 5000.00)
    K->>P: OrderCreated
    P->>P: charge declined (amount above approval limit)
    P->>P: INSERT payment (FAILED) + outbox (PaymentFailed), one transaction
    P->>K: PaymentFailed {reason}
    K->>O: PaymentFailed
    O->>O: order PENDING → CANCELLED, cancellationReason = reason
```

### Infrastructure failures — retries, redelivery and dead letters

```mermaid
sequenceDiagram
    autonumber
    participant O as order-service
    participant ODB as orders DB
    participant K as Kafka
    participant DLT as payment-events.DLT

    Note over O,K: Broker unavailable while relaying
    O->>K: send OrderCreated
    K--xO: timeout
    O->>ODB: row stays unpublished (transaction commits only the acked prefix)
    O->>K: next poll: send again → ack → mark published

    Note over O,K: Crash after ack, before marking published
    O->>K: send PaymentX … ack
    O--xODB: process dies before COMMIT
    O->>K: after restart the row is sent again (duplicate)
    K->>O: same message-id delivered twice
    O->>ODB: INSERT processed_messages → 0 rows → skip

    Note over O,DLT: Transient error in a consumer
    K->>O: PaymentCompleted
    O--xODB: DB failover (transaction rolled back, marker too)
    O->>O: retry in place: 1 s, 2 s, 4 s, 8 s (partition order kept)
    O->>ODB: succeeds on retry

    Note over O,DLT: Permanent error (bad payload, forbidden transition)
    K->>O: record without message-id header
    O->>DLT: publish immediately with exception headers, no retries
    O->>K: commit offset, continue with the next record
```

## Cross-cutting concerns

- **Ordering.** All events are keyed by order id, so one order's events live on one partition and
  are processed sequentially by one consumer thread. Retries are blocking for the same reason.
- **Delivery semantics.** At-least-once from outbox to consumer; effectively-once processing via
  the idempotency guard ([ADR 0003](adr/0003-idempotent-consumers.md)).
- **Tracing.** HTTP requests start a trace; the outbox stores its `traceparent`, the relay continues
  it, and Kafka observations propagate it through record headers. One order = one trace across both
  services.
- **Metrics.** `outbox_messages_pending|published|failed`, `messaging_messages_duplicate`,
  `messaging_messages_dead_lettered`, `orders_transitions`, `payments_processed`, plus Spring's
  HTTP, JDBC pool, Kafka listener and JVM metrics. Exposed at `/actuator/prometheus` and pushed via
  OTLP when enabled.
- **Health.** `/actuator/health/liveness` and `/actuator/health/readiness` for Kubernetes probes.
- **Configuration.** Twelve-factor: everything that differs between environments is an environment
  variable with a local default (see the README).
