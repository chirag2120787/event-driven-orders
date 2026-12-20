package io.github.chirag2120787.eventdriven.contracts;

/**
 * Kafka topics shared between services. Every record is keyed by order id, so all events of one
 * order land on the same partition and are consumed in the order they were produced.
 */
public final class Topics {

    public static final String ORDER_EVENTS = "order-events";
    public static final String PAYMENT_EVENTS = "payment-events";

    /** Suffix of the dead-letter topic that receives records a consumer gave up on. */
    public static final String DEAD_LETTER_SUFFIX = ".DLT";

    private Topics() {
    }

    public static String deadLetterTopicOf(String topic) {
        return topic + DEAD_LETTER_SUFFIX;
    }
}
