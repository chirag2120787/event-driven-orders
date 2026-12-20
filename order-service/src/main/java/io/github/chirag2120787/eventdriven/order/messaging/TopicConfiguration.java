package io.github.chirag2120787.eventdriven.order.messaging;

import io.github.chirag2120787.eventdriven.contracts.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Declares the topic this service produces to and the dead-letter topic of the one it consumes;
 * KafkaAdmin creates them on startup if missing.
 */
@Configuration(proxyBeanMethods = false)
class TopicConfiguration {

    private final int partitions;
    private final short replicas;

    TopicConfiguration(
            @Value("${messaging.topics.partitions}") int partitions,
            @Value("${messaging.topics.replicas}") short replicas) {
        this.partitions = partitions;
        this.replicas = replicas;
    }

    @Bean
    NewTopic orderEventsTopic() {
        return TopicBuilder.name(Topics.ORDER_EVENTS).partitions(partitions).replicas(replicas).build();
    }

    @Bean
    NewTopic paymentEventsDeadLetterTopic() {
        return TopicBuilder.name(Topics.deadLetterTopicOf(Topics.PAYMENT_EVENTS))
                .partitions(partitions).replicas(replicas).build();
    }
}
