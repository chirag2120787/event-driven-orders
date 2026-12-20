package io.github.chirag2120787.eventdriven.payment.messaging;

import io.github.chirag2120787.eventdriven.contracts.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/** Declares the topic this service produces to and the dead-letter topic of the one it consumes. */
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
    NewTopic paymentEventsTopic() {
        return TopicBuilder.name(Topics.PAYMENT_EVENTS).partitions(partitions).replicas(replicas).build();
    }

    @Bean
    NewTopic orderEventsDeadLetterTopic() {
        return TopicBuilder.name(Topics.deadLetterTopicOf(Topics.ORDER_EVENTS))
                .partitions(partitions).replicas(replicas).build();
    }
}
