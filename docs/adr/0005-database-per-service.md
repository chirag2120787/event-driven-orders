# 0005 — Database per service

- **Status:** Accepted
- **Date:** 2026-12-20

## Context

order-service and payment-service could share one schema: payment-service could simply update
`orders.status` itself. That is tempting for a small system and is how many monoliths-in-disguise
start. It also means:

- Schema changes in one service break the other at runtime, so deployments must be coordinated.
- Business rules (which transitions are allowed) can be bypassed by anyone with a connection.
- Load, locks and outages in one service's tables affect the other.
- Ownership of data is unclear, which makes GDPR deletion and auditing hard.

## Decision

Each service owns its data exclusively:

- order-service: database `orders` with `orders`, `outbox_messages`, `processed_messages`.
- payment-service: database `payments` with `payments`, `outbox_messages`, `processed_messages`.
- Each service has its own database role and Flyway migrations; Hibernate only validates the schema.
- The **only** way to read or change another service's data is its published events (or, if ever
  needed, its API). No cross-database queries, no shared tables.

Locally, both databases run on one Postgres container to keep the stack light; the boundary is
enforced by separate databases and roles (`REVOKE ALL … FROM PUBLIC`). In production each service
gets its own instance or cluster.

## Consequences

**Positive**

- Services deploy and evolve their schemas independently.
- Invariants are enforced in one place: only order-service can change an order.
- Each database can be sized, tuned and backed up for its own workload.

**Negative**

- No cross-service joins or transactions. Consistency is eventual and coordinated by a saga
  ([ADR 0004](0004-choreographed-saga.md)) through the outbox
  ([ADR 0001](0001-transactional-outbox-with-polling-publisher.md)).
- Queries spanning services ("orders with their payment details") need an API composition or a
  read model fed by events.
- Some infrastructure tables (`outbox_messages`, `processed_messages`) are duplicated per service.
  Their code is shared through the `messaging` module, while each service keeps its own migrations
  so it stays the sole owner of its schema.
- More databases to operate.
