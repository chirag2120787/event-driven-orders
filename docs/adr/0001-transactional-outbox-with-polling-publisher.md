# 0001 — Transactional outbox with a polling publisher, not CDC

- **Status:** Accepted
- **Date:** 2026-12-20

## Context

Placing an order must do two things: store the order in Postgres and tell the rest of the system
about it on Kafka. Postgres and Kafka do not share a transaction. Every naive ordering of the two
writes loses or invents data:

- *DB commit, then Kafka send* — the process dies or the broker is unreachable after the commit:
  the order exists, but payment never hears about it and it stays `PENDING` forever.
- *Kafka send, then DB commit* — the commit fails: payment charges a customer for an order that
  does not exist.

XA/2PC across Postgres and Kafka is not available (Kafka transactions only cover Kafka) and would
couple the availability of both systems anyway.

The transactional outbox solves this: the event is inserted into an `outbox_messages` table in the
*same local transaction* as the business change, and a separate process moves committed rows to
Kafka. The open question is how rows get from the table to Kafka:

1. **Polling publisher** — the service itself periodically selects unpublished rows, sends them and
   marks them as published.
2. **Change data capture (CDC)** — Debezium tails the Postgres write-ahead log through a logical
   replication slot and publishes outbox inserts via Kafka Connect (outbox event router).

## Decision

Use a **polling publisher** inside each service (`OutboxRelay` in the `messaging` module):

- Every 500 ms (configurable), lock up to 100 unpublished rows with
  `SELECT … FOR UPDATE SKIP LOCKED`, ordered by creation time.
- Send them to Kafka keyed by aggregate id, with `message-id` and `event-type` headers, and wait for
  the broker acknowledgements (`acks=all`, idempotent producer).
- Mark only the acknowledged *prefix* of the batch as published. If message *n* fails, messages
  after *n* stay unpublished even if they were sent, so nothing overtakes an earlier event.
- Purge published rows after a retention period (7 days by default).
- The row stores the W3C `traceparent` of the creating transaction so traces survive the hop.

## Consequences

**Positive**

- No extra infrastructure: no Kafka Connect cluster, no replication slot, no Debezium upgrades.
  The whole mechanism is ~200 lines of code that the team owns, tests and can debug with SQL.
- Works on any Postgres (managed services included) without `wal_level=logical` or replication
  privileges.
- `SKIP LOCKED` lets several service instances relay in parallel without double-sending.
- The outbox is also an audit log of what was published and when.

**Negative**

- **At-least-once, not exactly-once.** A crash between the broker ack and the commit that marks the
  row re-sends it. Consumers must be idempotent ([ADR 0003](0003-idempotent-consumers.md)).
- **Latency floor** of up to one poll interval (500 ms by default) plus send time.
- **Polling load**: an indexed query per instance per interval even when idle. The partial index
  `WHERE published_at IS NULL` keeps it cheap, but it is not free at very high instance counts.
- **Long-ish transactions**: the relay holds row locks while waiting for broker acks, bounded by
  `batch-size` × send timeout. Short producer timeouts (`max.block.ms`, `delivery.timeout.ms`)
  keep this in check.
- **Ordering across instances**: with several relay instances, two events of the *same* aggregate
  could be locked by different instances and published out of order. In this system every topic
  carries at most one event per aggregate (one `OrderCreated`, one payment outcome), so it does not
  matter. If an aggregate starts emitting event streams, run the relay as a single active instance
  (ShedLock/leader election) or switch to CDC.

## When to revisit

Move to Debezium CDC when one of these becomes true:

- Throughput where polling latency or database load becomes noticeable (thousands of events/s).
- Many services need an outbox and a platform team can run Kafka Connect for all of them.
- Strict per-aggregate ordering with multiple writers is required.

The outbox table already has what Debezium's outbox event router needs (id, key, event type,
payload); the router can be configured to emit the same `message-id`/`event-type` headers, so the
switch stays on the producing side and consumers do not change.
