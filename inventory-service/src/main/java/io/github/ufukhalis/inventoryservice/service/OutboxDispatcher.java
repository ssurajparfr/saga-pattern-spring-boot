package io.github.ufukhalis.inventoryservice.service;

import io.github.ufukhalis.inventoryservice.repository.InventoryRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.concurrent.TimeUnit;

/** One bounded delivery cycle; callers must serialize cycles for a given store. */
public class OutboxDispatcher {
    private static final Logger logger = LoggerFactory.getLogger(OutboxDispatcher.class);
    private static final int ATTEMPTS = 3;
    private static final int BATCH_SIZE = 100;
    private long cursor;
    private final InventoryRepository repository;
    private final KafkaTemplate<String, String> template;

    public OutboxDispatcher(InventoryRepository repository, KafkaTemplate<String, String> template) {
        this.repository = repository;
        this.template = template;
    }

    public synchronized void dispatch() {
        java.util.List<InventoryRepository.Intent> pending;
        try {
            pending = repository.pendingBatch(cursor, BATCH_SIZE);
            if (pending.isEmpty() && cursor != 0) {
                cursor = 0;
                pending = repository.pendingBatch(cursor, BATCH_SIZE);
            }
        } catch (RuntimeException e) {
            logger.warn("Outbox read failed outcome=pending");
            return;
        }
        for (var intent : pending) {
            cursor = intent.id();
            for (int attempt = 1; attempt <= ATTEMPTS; attempt++) {
                try {
                    template.send(intent.destination(), intent.key(), intent.payload()).get(5, TimeUnit.SECONDS);
                    repository.removeIntent(intent.id());
                    logger.info("Outbox acknowledged correlation={} attempt={}", intent.correlationId(), attempt);
                    break;
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    logger.warn("Outbox interrupted correlation={} attempt={} pending", intent.correlationId(), attempt);
                    return;
                } catch (Exception e) {
                    logger.warn("Outbox send or acknowledgement recording failed correlation={} attempt={} pending={}",
                            intent.correlationId(), attempt, attempt == ATTEMPTS);
                }
            }
        }
    }
}
