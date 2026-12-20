package io.github.chirag2120787.eventdriven.messaging.consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.mock;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class IdempotencyGuardTest {

    private final ProcessedMessageRepository repository = mock(ProcessedMessageRepository.class);
    private final SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
    private final IdempotencyGuard guard = new IdempotencyGuard(repository, Clock.systemUTC(), meterRegistry);

    @Test
    void firstDeliveryIsClaimed() {
        UUID messageId = UUID.randomUUID();
        given(repository.insertIfAbsent(eq("consumer-a"), eq(messageId), any())).willReturn(1);

        assertThat(guard.claim("consumer-a", messageId)).isTrue();
        assertThat(meterRegistry.find("messaging.messages.duplicate").counter()).isNull();
    }

    @Test
    void redeliveryIsRejectedAndCounted() {
        UUID messageId = UUID.randomUUID();
        given(repository.insertIfAbsent(eq("consumer-a"), eq(messageId), any())).willReturn(0);

        assertThat(guard.claim("consumer-a", messageId)).isFalse();
        assertThat(meterRegistry.counter("messaging.messages.duplicate", "consumer", "consumer-a").count())
                .isEqualTo(1);
    }
}
