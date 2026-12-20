package io.github.chirag2120787.eventdriven.messaging;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.chirag2120787.eventdriven.messaging.consumer.ConsumerRetryProperties;
import io.github.chirag2120787.eventdriven.messaging.consumer.DeadLetterErrorHandlerFactory;
import io.github.chirag2120787.eventdriven.messaging.consumer.IdempotencyGuard;
import io.github.chirag2120787.eventdriven.messaging.consumer.ProcessedMessageRepository;
import io.github.chirag2120787.eventdriven.messaging.outbox.Outbox;
import io.github.chirag2120787.eventdriven.messaging.outbox.OutboxCleanup;
import io.github.chirag2120787.eventdriven.messaging.outbox.OutboxProperties;
import io.github.chirag2120787.eventdriven.messaging.outbox.OutboxRelay;
import io.github.chirag2120787.eventdriven.messaging.outbox.OutboxRepository;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.AutoConfigurationPackage;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.data.jpa.JpaRepositoriesAutoConfiguration;
import org.springframework.boot.autoconfigure.orm.jpa.HibernateJpaAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Wires the outbox, the idempotent-consumer guard and the dead-letter error handler into any
 * service that has this module on its classpath. Spring Boot applies the {@link CommonErrorHandler}
 * bean to every {@code @KafkaListener} container.
 *
 * <p>{@link AutoConfigurationPackage} adds this package to the ones scanned for JPA entities and
 * repositories, which is why it has to run before the JPA auto-configurations.
 */
@AutoConfiguration(before = {HibernateJpaAutoConfiguration.class, JpaRepositoriesAutoConfiguration.class})
@AutoConfigurationPackage
@EnableScheduling
@EnableConfigurationProperties({OutboxProperties.class, ConsumerRetryProperties.class})
public class MessagingAutoConfiguration {

    @Bean
    Outbox outbox(OutboxRepository repository, ObjectMapper objectMapper, Clock clock) {
        return new Outbox(repository, objectMapper, clock);
    }

    @Bean
    @ConditionalOnProperty(name = "outbox.relay-enabled", matchIfMissing = true)
    OutboxRelay outboxRelay(
            OutboxRepository repository,
            KafkaTemplate<String, String> kafkaTemplate,
            TransactionTemplate transactionTemplate,
            OutboxProperties properties,
            Clock clock,
            MeterRegistry meterRegistry) {
        return new OutboxRelay(repository, kafkaTemplate, transactionTemplate, properties, clock, meterRegistry);
    }

    @Bean
    OutboxCleanup outboxCleanup(OutboxRepository repository, OutboxProperties properties, Clock clock) {
        return new OutboxCleanup(repository, properties, clock);
    }

    @Bean
    IdempotencyGuard idempotencyGuard(ProcessedMessageRepository repository, Clock clock, MeterRegistry meterRegistry) {
        return new IdempotencyGuard(repository, clock, meterRegistry);
    }

    @Bean
    CommonErrorHandler kafkaErrorHandler(
            KafkaTemplate<String, String> kafkaTemplate, ConsumerRetryProperties retry, MeterRegistry meterRegistry) {
        return DeadLetterErrorHandlerFactory.create(kafkaTemplate, retry, meterRegistry);
    }
}
