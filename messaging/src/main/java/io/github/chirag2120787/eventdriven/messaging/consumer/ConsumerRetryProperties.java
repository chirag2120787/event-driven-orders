package io.github.chirag2120787.eventdriven.messaging.consumer;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Exponential back-off for failed records before they are dead-lettered. The defaults retry four
 * times over roughly 15 seconds, which rides out a database failover or a short broker hiccup
 * while staying well below {@code max.poll.interval.ms}.
 */
@ConfigurationProperties("messaging.consumer.retry")
public record ConsumerRetryProperties(
        @DefaultValue("4") int maxRetries,
        @DefaultValue("1s") Duration initialInterval,
        @DefaultValue("2.0") double multiplier,
        @DefaultValue("10s") Duration maxInterval) {
}
