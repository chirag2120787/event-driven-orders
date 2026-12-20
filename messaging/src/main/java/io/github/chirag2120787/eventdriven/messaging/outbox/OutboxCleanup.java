package io.github.chirag2120787.eventdriven.messaging.outbox;

import java.time.Clock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.transaction.annotation.Transactional;

/** Deletes published messages once they are older than the configured retention. */
public class OutboxCleanup {

    private static final Logger log = LoggerFactory.getLogger(OutboxCleanup.class);

    private final OutboxRepository repository;
    private final OutboxProperties properties;
    private final Clock clock;

    public OutboxCleanup(OutboxRepository repository, OutboxProperties properties, Clock clock) {
        this.repository = repository;
        this.properties = properties;
        this.clock = clock;
    }

    @Scheduled(fixedDelayString = "${outbox.cleanup-interval:1h}")
    @Transactional
    public void deleteExpired() {
        int deleted = repository.deletePublishedBefore(clock.instant().minus(properties.retention()));
        if (deleted > 0) {
            log.info("Deleted {} published outbox messages older than {}", deleted, properties.retention());
        }
    }
}
