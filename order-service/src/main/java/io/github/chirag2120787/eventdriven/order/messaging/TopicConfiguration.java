package io.github.chirag2120787.eventdriven.order.messaging;

import io.github.chirag2120787.eventdriven.contracts.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/** Declares the topics this service produces to; KafkaAdmin creates them on startup if missing. */
@Configuration(proxyBeanMethods = false)
class TopicConfiguration {

    @Bean
    NewTopic orderEventsTopic(
            @Value("${messaging.topics.partitions}") int partitions,
            @Value("${messaging.topics.replicas}") short replicas) {
        return TopicBuilder.name(Topics.ORDER_EVENTS).partitions(partitions).replicas(replicas).build();
    }
}
