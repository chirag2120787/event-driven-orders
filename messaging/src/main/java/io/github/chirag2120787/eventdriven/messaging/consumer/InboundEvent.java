package io.github.chirag2120787.eventdriven.messaging.consumer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.chirag2120787.eventdriven.contracts.EventHeaders;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;

/**
 * A consumed event with its envelope headers validated. Payloads stay raw JSON until the listener
 * picks the target type from {@link #eventType()}, so unknown event types can be skipped without
 * failing deserialization.
 */
public record InboundEvent(UUID messageId, String eventType, String payload) {

    public static InboundEvent from(ConsumerRecord<String, String> record) {
        String messageId = requiredHeader(record, EventHeaders.MESSAGE_ID);
        String eventType = requiredHeader(record, EventHeaders.EVENT_TYPE);
        if (record.value() == null) {
            throw new NonRetryableMessageException("Record at " + position(record) + " has no payload");
        }
        try {
            return new InboundEvent(UUID.fromString(messageId), eventType, record.value());
        } catch (IllegalArgumentException e) {
            throw new NonRetryableMessageException("Invalid message id '" + messageId + "' at " + position(record), e);
        }
    }

    public <T> T payloadAs(Class<T> type, ObjectMapper objectMapper) {
        try {
            return objectMapper.readValue(payload, type);
        } catch (JsonProcessingException e) {
            throw new NonRetryableMessageException(
                    "Cannot read %s payload of message %s".formatted(eventType, messageId), e);
        }
    }

    private static String requiredHeader(ConsumerRecord<String, String> record, String name) {
        Header header = record.headers().lastHeader(name);
        if (header == null || header.value() == null) {
            throw new NonRetryableMessageException("Record at " + position(record) + " lacks header " + name);
        }
        return new String(header.value(), StandardCharsets.UTF_8);
    }

    private static String position(ConsumerRecord<?, ?> record) {
        return record.topic() + "-" + record.partition() + "@" + record.offset();
    }
}
