package io.github.chirag2120787.eventdriven.contracts;

/** Kafka record headers every event carries in addition to its JSON payload. */
public final class EventHeaders {

    /** Unique id of the event (the outbox row id). Consumers deduplicate on it. */
    public static final String MESSAGE_ID = "message-id";

    /** Logical event type, e.g. {@value OrderCreated#TYPE}. Selects the payload schema. */
    public static final String EVENT_TYPE = "event-type";

    private EventHeaders() {
    }
}
