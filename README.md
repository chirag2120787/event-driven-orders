# Event-Driven Orders

**An order and payment system on Spring Boot 3 and Kafka, built the way you would run it in production: transactional outbox, idempotent consumers, retries with dead-lettering, a choreographed saga, and tracing end to end.**

[![CI](https://github.com/chirag2120787/event-driven-orders/actions/workflows/ci.yml/badge.svg)](https://github.com/chirag2120787/event-driven-orders/actions/workflows/ci.yml)
![Java 21](https://img.shields.io/badge/Java-21-blue)
![Spring Boot 3.5](https://img.shields.io/badge/Spring%20Boot-3.5-brightgreen)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

A customer places an order over REST. `order-service` stores it as `PENDING` and publishes
`OrderCreated`. `payment-service` charges the order and publishes `PaymentCompleted` or
`PaymentFailed`, and `order-service` moves the order to `PAID` or `CANCELLED`. The domain is kept
small on purpose. The point of the repository is everything around it: no lost events, no double
charges, no stuck orders, and every failure visible.

## Architecture

```mermaid
flowchart LR
    client([Client]) -- "POST /api/orders" --> order

    subgraph order-service
        order[REST API] --> otx[("orders + outbox<br/>one transaction")]
        orelay[Outbox relay] -- polls --> otx
        olistener[Payment listener<br/>idempotent] -- "PENDING → PAID / CANCELLED" --> otx
    end

    subgraph payment-service
        plistener[Order listener<br/>idempotent] --> ptx[("payment + outbox<br/>one transaction")]
        prelay[Outbox relay] -- polls --> ptx
    end

    orelay -- "OrderCreated<br/>key = orderId" --> oe{{order-events}}
    oe --> plistener
    prelay -- "PaymentCompleted / PaymentFailed<br/>key = orderId" --> pe{{payment-events}}
    pe --> olistener

    plistener -. "poison / exhausted retries" .-> oedlt{{order-events.DLT}}
    olistener -. "poison / exhausted retries" .-> pedlt{{payment-events.DLT}}
```

C4 context and container diagrams, the state machine and sequence diagrams for the happy path
and the failure paths are in **[docs/architecture.md](docs/architecture.md)**.

| Module            | What it contains                                                                                     |
|-------------------|------------------------------------------------------------------------------------------------------|
| `event-contracts` | Topic names, headers and event records shared by producer and consumer                               |
| `messaging`       | Outbox and relay, idempotency guard, retry and DLT error handler, trace propagation (Spring Boot auto-configuration) and Testcontainers test fixtures |
| `order-service`   | REST API, `Order` aggregate and saga state, Flyway migrations, payment-events listener               |
| `payment-service` | `OrderCreated` listener, payment gateway port with a deterministic simulator, Flyway migrations      |

**Tech:** Java 21, Spring Boot 3.5, Spring Data JPA, Flyway, PostgreSQL 17, Spring for Apache Kafka,
Kafka 3.9 (KRaft), Micrometer and OpenTelemetry, Grafana LGTM, JUnit 5, Testcontainers, k6, Gradle
(Kotlin DSL), GitHub Actions.

## Run it in one command

Requirements: Docker with Compose v2.

```bash
docker compose up
```

This builds both services and starts Postgres, Kafka, Grafana LGTM, `order-service` (`:8080`) and
`payment-service` (`:8081`). The first build downloads Gradle dependencies and takes a few minutes.

| URL                                    | What                                  |
|----------------------------------------|---------------------------------------|
| http://localhost:8080/api/orders       | Order API                             |
| http://localhost:8080/actuator/health  | Health (also `/liveness`, `/readiness`) |
| http://localhost:8080/actuator/prometheus | Metrics (same on `:8081`)          |
| http://localhost:3000                  | Grafana: traces (Tempo) and metrics   |

To run the services from your IDE instead, start only the infrastructure with
`docker compose up postgres kafka lgtm` and run `./gradlew :order-service:bootRun` and
`./gradlew :payment-service:bootRun`. The defaults point at `localhost`.

## Try it

**Happy path.** The payment is approved and the order becomes `PAID`:

```bash
curl -si -X POST localhost:8080/api/orders \
  -H 'Content-Type: application/json' \
  -d '{"customerId": "c-42", "amount": 49.90, "currency": "EUR"}'
```

```http
HTTP/1.1 202 Accepted
Location: /api/orders/fcb4dfb2-0d05-4d3e-8d4d-af6b940072a9

{"id":"fcb4dfb2-…","customerId":"c-42","amount":49.90,"currency":"EUR","status":"PENDING",…}
```

```bash
curl -s localhost:8080/api/orders/fcb4dfb2-0d05-4d3e-8d4d-af6b940072a9
# {"id":"fcb4dfb2-…","status":"PAID","cancellationReason":null,…}
```

The API returns `202 Accepted` because settlement is asynchronous. Clients poll the `Location`
URL until the order leaves `PENDING`, which usually takes well under a second.

**Compensation.** The simulated provider declines anything above `PAYMENT_APPROVAL_LIMIT`
(default 1000.00), so the order is cancelled:

```bash
curl -s -X POST localhost:8080/api/orders -H 'Content-Type: application/json' \
  -d '{"customerId": "c-43", "amount": 5000, "currency": "EUR"}'
# a moment later, GET it:
# {"status":"CANCELLED","cancellationReason":"Amount exceeds approval limit of 1000.00 EUR",…}
```

**Validation.** Errors come back as RFC 9457 problem details:

```bash
curl -s -X POST localhost:8080/api/orders -H 'Content-Type: application/json' \
  -d '{"customerId": "", "amount": -1, "currency": "euro"}'
# {"title":"Bad Request","status":400,"errors":{"amount":"must be greater than or equal to 0.01",
#  "currency":"must be an ISO 4217 code like EUR","customerId":"must not be blank"},…}
```

**Dead letter.** Publish a record without the envelope headers and watch it land in the DLT:

```bash
echo 'not json at all' | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic payment-events

docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic payment-events.DLT --from-beginning --property print.headers=true
# kafka_dlt-exception-cause-fqcn:…NonRetryableMessageException, kafka_dlt-original-topic:payment-events, …
```

**One trace per order.** In Grafana go to Explore → Tempo and search for `service.name = order-service`.
A single trace covers the HTTP request, the outbox relay, the Kafka hop, payment processing and
the saga update in `order-service`.

## How failure handling works

| Concern | Mechanism | Where |
|---|---|---|
| **No lost events (dual write)** | The order and its event are written in **one local transaction** (transactional outbox). A relay publishes committed rows to Kafka and marks them published only after the broker acknowledges (`acks=all`, idempotent producer). If the broker is down, rows wait in the table. | [`Outbox`](messaging/src/main/java/io/github/chirag2120787/eventdriven/messaging/outbox/Outbox.java), [`OutboxRelay`](messaging/src/main/java/io/github/chirag2120787/eventdriven/messaging/outbox/OutboxRelay.java), [ADR 0001](docs/adr/0001-transactional-outbox-with-polling-publisher.md) |
| **No double processing (idempotency)** | Delivery is at-least-once. Every event carries a stable `message-id`. Consumers insert `(consumer, message_id)` into `processed_messages` with `ON CONFLICT DO NOTHING` **in the same transaction** as the business change, so duplicates are skipped and a failed attempt leaves no marker. payment-service also has a unique `order_id` and passes the order id to the provider as idempotency key. | [`IdempotencyGuard`](messaging/src/main/java/io/github/chirag2120787/eventdriven/messaging/consumer/IdempotencyGuard.java), [ADR 0003](docs/adr/0003-idempotent-consumers.md) |
| **Transient errors (retries)** | A failed record is retried in place with exponential back-off (1 s, 2 s, 4 s, 8 s, capped at 10 s, 4 retries; configurable). Retrying in place keeps partition order. | [`DeadLetterErrorHandlerFactory`](messaging/src/main/java/io/github/chirag2120787/eventdriven/messaging/consumer/DeadLetterErrorHandlerFactory.java) |
| **Poison messages (DLQ)** | Records that cannot succeed are published to `<topic>.DLT` **immediately**, with the exception and original topic/partition/offset as headers. This covers missing headers, unreadable JSON, unknown orders and transitions the saga forbids. Records that exhaust their retries go to the same place. The partition keeps moving, and `messaging_messages_dead_lettered_total` tells you something needs attention. | [`NonRetryableMessageException`](messaging/src/main/java/io/github/chirag2120787/eventdriven/messaging/consumer/NonRetryableMessageException.java) |
| **Ordering** | Every record is keyed by **order id**, so all events of one order share a partition and are processed in order by one consumer thread. Within a batch the relay marks only the acknowledged prefix as published, so a failed send never lets a later event overtake an earlier one. | [ADR 0002](docs/adr/0002-kafka-as-event-backbone.md) |
| **Invalid state changes** | The `Order` aggregate allows only `PENDING → PAID` and `PENDING → CANCELLED`. Anything else throws, and the event is dead-lettered instead of corrupting state. Optimistic locking (`@Version`) guards concurrent updates. | [`Order`](order-service/src/main/java/io/github/chirag2120787/eventdriven/order/domain/Order.java) |
| **Schema evolution** | Consumers ignore unknown event types (tolerant reader). Payloads only evolve additively. | [`event-contracts`](event-contracts/src/main/java/io/github/chirag2120787/eventdriven/contracts) |

## Testing

```bash
./gradlew build
```

- **Unit tests** cover the aggregate's transition rules, the application services, the REST layer
  (`@WebMvcTest`, validation and problem details), the outbox relay's ack-prefix logic, envelope
  parsing, the idempotency guard and the listeners' dispatch and error mapping.
- **Integration tests** (`*IntegrationTest`) boot each service against **real Postgres and Kafka
  in Testcontainers**, using the same images as `docker-compose.yml`. They cover:
  - order → outbox → `order-events`, with headers
  - the `PAID` and `CANCELLED` saga steps
  - a redelivered message processed exactly once
  - a malformed record and a forbidden transition both dead-lettered
  - approval, decline, duplicate and replayed `OrderCreated` charged exactly once in payment-service
- Integration tests are **skipped, not failed**, when no Docker daemon is available
  (`@Testcontainers(disabledWithoutDocker = true)`). CI runs them on every push.
- **Load test:** [`load/create-orders.js`](load/create-orders.js) (k6) drives a constant arrival rate
  and measures the time until the saga settles each order. See [load/README.md](load/README.md).

## Configuration

Everything that differs between environments is an environment variable. The defaults are for
local development only.

| Variable | Default | Used by |
|---|---|---|
| `DB_URL`, `DB_USERNAME`, `DB_PASSWORD` | `jdbc:postgresql://localhost:5432/orders` (or `payments`), local dev credentials | both |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | both |
| `KAFKA_TOPIC_PARTITIONS`, `KAFKA_TOPIC_REPLICAS` | `3`, `1` | both |
| `KAFKA_LISTENER_CONCURRENCY` | `3` | both |
| `OUTBOX_POLL_INTERVAL`, `OUTBOX_BATCH_SIZE`, `OUTBOX_RETENTION` | `500ms`, `100`, `7d` | both |
| `CONSUMER_MAX_RETRIES`, `CONSUMER_RETRY_INITIAL_INTERVAL`, `CONSUMER_RETRY_MAX_INTERVAL` | `4`, `1s`, `10s` | both |
| `TRACING_SAMPLING_PROBABILITY` | `1.0` | both |
| `OTLP_TRACING_ENDPOINT` | `http://localhost:4318/v1/traces` | both |
| `OTLP_METRICS_ENABLED`, `OTLP_METRICS_ENDPOINT` | `false`, `http://localhost:4318/v1/metrics` | both |
| `PAYMENT_APPROVAL_LIMIT` | `1000.00` | payment-service |
| `SERVER_PORT` | `8080` / `8081` | both |

Docker Compose reads `POSTGRES_PASSWORD`, `ORDERS_DB_PASSWORD` and `PAYMENTS_DB_PASSWORD` from the
environment or from a `.env` file, which git ignores.

## Design decisions

| ADR | Decision |
|---|---|
| [0001](docs/adr/0001-transactional-outbox-with-polling-publisher.md) | Transactional outbox with a **polling publisher** rather than Debezium CDC: no Kafka Connect to run, and when to switch |
| [0002](docs/adr/0002-kafka-as-event-backbone.md) | **Kafka** over RabbitMQ: per-key ordering, replay, independent consumers |
| [0003](docs/adr/0003-idempotent-consumers.md) | **Idempotent consumers** with a processed-message table in the business transaction; retry vs. dead-letter policy |
| [0004](docs/adr/0004-choreographed-saga.md) | **Choreographed saga** for two participants, and when to move to orchestration |
| [0005](docs/adr/0005-database-per-service.md) | **Database per service**, enforced by separate databases and roles even locally |

## What I'd do next in production

- **Schema governance.** Avro or Protobuf with a schema registry and compatibility checks in CI,
  in place of hand-written JSON contracts, plus consumer-driven contract tests between the services.
- **Idempotent API.** Accept an `Idempotency-Key` header on `POST /api/orders` so client retries
  after a timeout don't create duplicate orders.
- **Stuck saga detection.** A scheduled job that cancels or escalates orders that stay `PENDING`
  longer than an SLA. Alert on the age of the oldest pending order, not only on counts.
- **DLT operations.** Alerts on `messaging_messages_dead_lettered_total`, and a small tool or
  runbook to inspect, fix and re-drive dead letters to the source topic.
- **Retention jobs** for `processed_messages`, kept longer than the topic retention. The outbox
  already has one.
- **Relay at scale.** Move to Debezium CDC once polling latency or load matters, or run the poller
  as a single leader (ShedLock) if an aggregate starts emitting event streams
  ([ADR 0001](docs/adr/0001-transactional-outbox-with-polling-publisher.md)).
- **Real payment provider.** Move the provider call out of the database transaction: record a
  `PAYMENT_REQUESTED` state, call the provider with the idempotency key, handle webhooks, and
  reconcile.
- **Security.** OAuth2 resource server (JWT) on the API, mTLS or SASL/SCRAM to Kafka with
  per-service ACLs, secrets from Vault or a cloud secret manager, and least-privilege database roles
  that are separate from the migration role.
- **Kubernetes.** A Helm chart with readiness and liveness probes (already exposed), a
  PodDisruptionBudget, an HPA on consumer lag (KEDA), and resource limits sized from the k6 results.
- **Kafka for real.** Replication factor 3, `min.insync.replicas=2`, rack awareness, and partition
  counts sized for peak consumer parallelism.
- **Dashboards and SLOs** as code: order settle-time p99, outbox backlog, consumer lag and DLT
  rate, with burn-rate alerts.

## License

[MIT](LICENSE) © 2026 Chirag Bansal
