# 0003 — Idempotent consumers with a processed-message table

- **Status:** Accepted
- **Date:** 2026-12-20

## Context

Delivery in this system is at-least-once by design:

- The outbox relay may publish a message twice if it crashes after the broker ack but before
  marking the row ([ADR 0001](0001-transactional-outbox-with-polling-publisher.md)).
- A consumer may process a record and crash before committing its offset; after a rebalance the
  record is delivered again.
- Operators may replay a topic or re-drive a dead-letter topic.

Processing a duplicate must not charge a customer twice, and must not try to move an order from
`PAID` to `PAID` (which the domain rejects).

Kafka's exactly-once semantics only cover Kafka-to-Kafka processing; our consumers write to Postgres.

## Decision

Make every consumer idempotent with a **processed-message table** checked in the **same database
transaction** as the business change:

1. Every event carries a unique `message-id` header (the outbox row id, stable across re-sends).
2. The listener runs in a transaction. Its first statement is
   `INSERT INTO processed_messages (consumer, message_id, …) ON CONFLICT DO NOTHING`.
   - 1 row inserted → first delivery, run the handler.
   - 0 rows → duplicate, skip (and count it in `messaging.messages.duplicate`).
3. The marker commits or rolls back together with the handler's changes. A handler failure leaves
   no marker behind, so the retry is processed normally.
4. The key is `(consumer, message_id)`, so two consumers in one service can each process the same
   message.

Where the domain has a natural key, it is enforced as a second line of defence: `payments.order_id`
is unique and payment-service checks it before charging, which also covers an upstream replay that
re-emits the same order under a *new* message id. The payment provider call takes the order id as
idempotency key for the same reason.

### Failure handling around it

- **Transient errors** (database failover, lock timeout): retried in place with exponential
  back-off (1 s → 10 s, 4 retries by default) by Spring Kafka's `DefaultErrorHandler`. Retrying in
  place keeps per-partition order.
- **Permanent errors** (missing headers, unreadable JSON, an unknown order, a transition the saga
  forbids): thrown as `NonRetryableMessageException` and published to `<topic>.DLT` immediately,
  with the exception and original coordinates in record headers.
- **Unknown event types** are ignored (tolerant reader), so producers can add event types without
  coordinating a lock-step deploy.

## Consequences

**Positive**

- Effectively-once *processing* on top of at-least-once *delivery*, with nothing more than a table
  and a unique constraint.
- Concurrency-safe: two parallel deliveries of the same message serialize on the primary key; the
  second sees a conflict once the first commits.
- Generic: the guard lives in the shared `messaging` module and every listener uses it the same way.

**Negative**

- One extra insert per consumed message, and a table that grows with traffic. It needs a retention
  job (keep markers longer than the longest possible redelivery window, e.g. topic retention plus
  margin); not implemented yet.
- Only works for side effects inside the same database. Calls to external systems inside the
  handler need their own idempotency (hence the provider idempotency key).
- Blocking retries hold up the partition; long outages exhaust retries and fill the DLT, which then
  needs re-driving after the fix.

## Alternatives considered

- **Idempotent-by-design handlers only** (e.g. "set status to PAID if PENDING"): works for simple
  state machines but not for side effects like charging money or emitting events; we use it as a
  complement, not a replacement.
- **Non-blocking retry topics** (`@RetryableTopic`): keep the partition flowing but give up per-key
  ordering during retries; not acceptable for saga events of the same order.
- **Kafka transactions / EOS**: do not cover the Postgres write.
