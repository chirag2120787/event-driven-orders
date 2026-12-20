package io.github.chirag2120787.eventdriven.messaging.consumer;

/**
 * Signals that retrying a message cannot succeed (malformed payload, missing header, a state
 * transition the business rules forbid). The error handler sends it to the dead-letter topic
 * immediately instead of burning through the retry budget.
 */
public class NonRetryableMessageException extends RuntimeException {

    public NonRetryableMessageException(String message) {
        super(message);
    }

    public NonRetryableMessageException(String message, Throwable cause) {
        super(message, cause);
    }
}
