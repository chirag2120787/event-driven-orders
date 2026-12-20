# 0004 — Choreographed saga for the order/payment workflow

- **Status:** Accepted
- **Date:** 2026-12-20

## Context

Placing an order spans two services with separate databases
([ADR 0005](0005-database-per-service.md)): order-service owns the order, payment-service owns the
payment. There is no distributed transaction, so consistency is reached with a saga: a sequence of
local transactions, each publishing an event that triggers the next, with compensating steps for
failures.

A saga can be coordinated in two ways:

- **Choreography** — each service reacts to events and publishes its own; no one is in charge.
- **Orchestration** — a central orchestrator (a class in order-service, or a workflow engine such as
  Temporal or Camunda) sends commands to participants and tracks the saga state.

## Decision

Use **choreography** for the current workflow:

```
order-service:   place order (PENDING)  ──OrderCreated──▶
payment-service:                         charge  ──PaymentCompleted──▶  order-service: PAID
                                                 ──PaymentFailed────▶  order-service: CANCELLED (compensation)
```

- The saga state lives on the order aggregate (`PENDING → PAID | CANCELLED`). Transitions are
  enforced by the domain model; any other transition throws and the event is dead-lettered.
- Each step is a local transaction that also writes the next event to the outbox, so a step and
  its event are atomic.
- Compensation is semantic: a failed payment cancels the order with the decline reason; nothing is
  deleted.

## Consequences

**Positive**

- Minimal coupling: payment-service knows nothing about orders beyond the `OrderCreated` contract;
  order-service does not call payment-service.
- No extra component to build, deploy or make highly available.
- Each service can be developed, deployed and scaled independently.

**Negative**

- The end-to-end flow is not written down in one place in code. Mitigations: this ADR, the sequence
  diagrams in [architecture.md](../architecture.md), and distributed tracing that shows one order's
  path across both services as a single trace.
- Harder to add time-based behaviour, e.g. "cancel orders stuck in `PENDING` for 15 minutes" —
  that needs a scheduler in order-service.
- Choreography scales badly with the number of steps: cyclic dependencies between services and
  "who reacts to what" questions appear quickly.

## When to revisit

Switch to orchestration when the workflow grows beyond two or three participants — e.g. adding
inventory reservation and shipping, with compensations that must run in reverse order — or when
timeouts and human steps appear. At that point an explicit orchestrator (or a workflow engine like
Temporal) keeps the process readable and observable, at the cost of a central component.
