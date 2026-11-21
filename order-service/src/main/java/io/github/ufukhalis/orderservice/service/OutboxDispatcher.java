package io.github.ufukhalis.orderservice.service;

import io.github.ufukhalis.orderservice.repository.OrderRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.concurrent.TimeUnit;

/** One bounded delivery cycle. PostgreSQL coordinates competing instances. */
public class OutboxDispatcher {
    private static final Logger logger = LoggerFactory.getLogger(OutboxDispatcher.class);
    private static final int ATTEMPTS = 3;
    private static final int BATCH_SIZE = 100;
    private long cursor;
    private final OrderRepository repository;
    private final KafkaTemplate<String, String> template;

    public OutboxDispatcher(OrderRepository repository, KafkaTemplate<String, String> template) {
        this.repository = repository;
        this.template = template;
    }

    public synchronized void dispatch() {
        java.util.List<OrderRepository.Intent> pending;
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
            try {
                repository.dispatchIntent(intent.id(), this::send);
            } catch (RuntimeException e) {
                logger.warn("Outbox acknowledgement recording failed correlation={} outcome=pending", intent.correlationId());
            }
            if (Thread.currentThread().isInterrupted()) return;
        }
    }

    private boolean send(OrderRepository.Intent intent) {
            for (int attempt = 1; attempt <= ATTEMPTS; attempt++) {
                try {
                    template.send(intent.destination(), intent.key(), intent.payload()).get(5, TimeUnit.SECONDS);
                    logger.info("Outbox acknowledged correlation={} attempt={}", intent.correlationId(), attempt);
                    return true;
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    logger.warn("Outbox interrupted correlation={} attempt={} pending", intent.correlationId(), attempt);
                    return false;
                } catch (Exception e) {
                    logger.warn("Outbox send or acknowledgement recording failed correlation={} attempt={} pending={}",
                            intent.correlationId(), attempt, attempt == ATTEMPTS);
                }
            }
            return false;
    }
}
