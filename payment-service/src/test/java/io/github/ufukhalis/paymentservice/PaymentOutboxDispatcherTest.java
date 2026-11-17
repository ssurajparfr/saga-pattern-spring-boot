package io.github.ufukhalis.paymentservice;

import io.github.ufukhalis.paymentservice.repository.PaymentRepository;
import io.github.ufukhalis.paymentservice.service.OutboxDispatcher;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.kafka.core.KafkaTemplate;
import java.nio.file.Path;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class PaymentOutboxDispatcherTest {
    @Test
    void retainsFailuresAndDeliversAfterReopen(@TempDir Path directory) {
        String url = "jdbc:h2:file:" + directory.resolve("store");
        var repository = new PaymentRepository(url);
        String id = UUID.randomUUID().toString();
        repository.reserveWithIntent("1", new java.math.BigDecimal("1.00"), id, "order-result-topic", accepted -> "{}");
        @SuppressWarnings("unchecked") KafkaTemplate<String, String> template = mock(KafkaTemplate.class);
        when(template.send("order-result-topic", id, "{}"))
                .thenThrow(new IllegalStateException("immediate"))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("async")))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("async")));
        var logger = (ch.qos.logback.classic.Logger) org.slf4j.LoggerFactory.getLogger(OutboxDispatcher.class);
        var appender = new ch.qos.logback.core.read.ListAppender<ch.qos.logback.classic.spi.ILoggingEvent>();
        appender.start(); logger.addAppender(appender);
        try {
            new OutboxDispatcher(repository, template).dispatch();
            var messages = appender.list.stream().map(event -> event.getFormattedMessage()).toList();
            assertEquals(3, messages.size());
            for (int attempt = 1; attempt <= 3; attempt++) {
                assertTrue(messages.get(attempt - 1).contains("correlation=" + id));
                assertTrue(messages.get(attempt - 1).contains("attempt=" + attempt));
                assertFalse(messages.get(attempt - 1).contains("immediate"));
                assertFalse(messages.get(attempt - 1).contains("async"));
            }
            assertTrue(messages.get(2).contains("pending=true"));
        } finally { logger.detachAppender(appender); }
        verify(template, times(3)).send("order-result-topic", id, "{}");
        assertEquals(1, repository.pendingIntents().size());
        var reopened = new PaymentRepository(url);
        when(template.send("order-result-topic", id, "{}")).thenReturn(CompletableFuture.completedFuture(null));
        new OutboxDispatcher(reopened, template).dispatch();
        assertTrue(reopened.pendingIntents().isEmpty());
    }
}
