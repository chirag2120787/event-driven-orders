package io.github.chirag2120787.eventdriven.messaging.outbox;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Clock;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/** Entry point for services that want to publish an event as part of their own transaction. */
public class Outbox {

    private final OutboxRepository repository;
    private final ObjectMapper objectMapper;
    private final OutboxTracing tracing;
    private final Clock clock;

    public Outbox(OutboxRepository repository, ObjectMapper objectMapper, OutboxTracing tracing, Clock clock) {
        this.repository = repository;
        this.objectMapper = objectMapper;
        this.tracing = tracing;
        this.clock = clock;
    }

    /**
     * Stores the event for asynchronous publication. Must run inside the caller's transaction:
     * appending outside of one would reintroduce the dual-write problem the outbox exists to solve.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void append(String topic, String key, String eventType, Object event) {
        repository.save(new OutboxMessage(
                topic, key, eventType, toJson(event), tracing.currentTraceParent(), clock.instant()));
    }

    private String toJson(Object event) {
        try {
            return objectMapper.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Cannot serialize " + event.getClass().getName(), e);
        }
    }
}
