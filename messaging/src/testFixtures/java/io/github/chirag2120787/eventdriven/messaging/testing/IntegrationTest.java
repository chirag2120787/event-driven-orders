package io.github.chirag2120787.eventdriven.messaging.testing;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * Boots the whole service against containerized Postgres and Kafka. Tests are skipped, not failed,
 * when no Docker daemon is reachable, so the unit tests still give fast feedback anywhere.
 * Polling and retry intervals are shortened to keep the suite fast.
 */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "outbox.poll-interval=100ms",
                "messaging.consumer.retry.max-retries=2",
                "messaging.consumer.retry.initial-interval=100ms",
                "messaging.consumer.retry.max-interval=200ms",
        })
@Import(IntegrationTestContainers.class)
@Testcontainers(disabledWithoutDocker = true)
public @interface IntegrationTest {
}
