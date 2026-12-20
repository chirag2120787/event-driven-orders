# 0002 — Kafka rather than RabbitMQ as the event backbone

- **Status:** Accepted
- **Date:** 2026-12-20

## Context

Services communicate through domain events (`OrderCreated`, `PaymentCompleted`, `PaymentFailed`).
We need a broker that:

1. Preserves the order of events *per order*: a consumer must never see a later event of an order
   before an earlier one.
2. Lets new consumers (analytics, notifications, a future shipping service) read the same events,
   including historical ones, without the producer knowing about them.
3. Supports replay after a consumer bug: rewind offsets and reprocess.
4. Scales horizontally with consumer instances.

Both Kafka and RabbitMQ are mature and well understood in the team's market; RabbitMQ is the
simpler operational choice for classic task queues.

## Decision

Use **Apache Kafka** (KRaft mode, no ZooKeeper).

- One topic per producing bounded context and event family: `order-events`, `payment-events`.
- **Every record is keyed by order id.** Kafka guarantees order within a partition and the default
  partitioner maps a key to a fixed partition, so all events of one order are consumed in order by
  exactly one consumer instance of a group.
- Producers use `acks=all` and idempotence to avoid loss and broker-side duplicates.
- Each consumer has a dead-letter topic `<topic>.DLT`.
- Topics are declared by the owning service; broker-side auto-creation is disabled.

## Consequences

**Positive**

- Per-key ordering and horizontal scaling come from the same mechanism (partitions).
- The log is retained independently of consumption: new consumers can start from the beginning,
  and existing ones can be rewound for replay — essential when a bug corrupted read models.
- Consumer groups make fan-out free: payment-service and any future service read independently.
- Rich ecosystem (Connect/Debezium for [CDC](0001-transactional-outbox-with-polling-publisher.md),
  Schema Registry, Streams) if the system grows.

**Negative**

- Operationally heavier than RabbitMQ; in production this means a managed offering (MSK, Confluent
  Cloud, Aiven) or a platform team running Strimzi.
- Parallelism is capped by partition count, and changing the partition count re-maps keys (breaks
  per-key ordering during the change). Partition count is therefore chosen up front (3 locally,
  sized for peak consumer parallelism in production).
- No per-message routing, priorities or delayed delivery. Retries with back-off are done in the
  consumer ([ADR 0003](0003-idempotent-consumers.md)); a poison message blocks its partition until
  retries are exhausted and it is dead-lettered.
- Head-of-line blocking: one slow record delays others on the same partition, which is the price
  of ordering.

## Alternatives considered

- **RabbitMQ** — excellent for work queues with per-message acks, routing and TTL-based delays.
  Rejected because ordering with competing consumers is not guaranteed, consumed messages are gone
  (no replay, no late subscribers without extra queues), and RabbitMQ Streams would close the gap
  only by adopting Kafka's model with a smaller ecosystem.
- **Postgres as a queue (`LISTEN/NOTIFY`, `SKIP LOCKED`)** — fine inside one service, but turns a
  database into the integration point between services, which [ADR 0005](0005-database-per-service.md)
  rules out.
