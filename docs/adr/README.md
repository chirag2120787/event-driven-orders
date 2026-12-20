# Architecture Decision Records

Short records of the decisions that shape this system, in the format proposed by Michael Nygard:
context, decision, consequences. A superseded decision is not deleted; it gets a new ADR that
references it.

| #                                                       | Decision                                                  | Status   |
|---------------------------------------------------------|-----------------------------------------------------------|----------|
| [0001](0001-transactional-outbox-with-polling-publisher.md) | Transactional outbox with a polling publisher, not CDC    | Accepted |
| [0002](0002-kafka-as-event-backbone.md)                 | Kafka rather than RabbitMQ as the event backbone          | Accepted |
| [0003](0003-idempotent-consumers.md)                    | Idempotent consumers with a processed-message table       | Accepted |
| [0004](0004-choreographed-saga.md)                      | Choreographed saga for the order/payment workflow         | Accepted |
| [0005](0005-database-per-service.md)                    | Database per service                                      | Accepted |
