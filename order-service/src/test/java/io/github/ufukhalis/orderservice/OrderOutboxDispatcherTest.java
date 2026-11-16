package io.github.ufukhalis.orderservice;

import io.github.ufukhalis.orderservice.model.OrderDTO;
import io.github.ufukhalis.orderservice.repository.OrderRepository;
import io.github.ufukhalis.orderservice.service.OutboxDispatcher;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.kafka.core.KafkaTemplate;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class OrderOutboxDispatcherTest {
    @Test
    void retainsImmediateAndAsyncFailuresAndDeliversAfterReopen(@TempDir Path directory) {
        String url = "jdbc:h2:file:" + directory.resolve("orders");
        var repository = new OrderRepository(url);
        String id = UUID.randomUUID().toString();
        repository.createWithIntent(new OrderDTO(id, "1", "2", 1, new BigDecimal("1.00"),
                "NEW", "order-service"), "order-topic", "{}");
        @SuppressWarnings("unchecked") KafkaTemplate<String, String> template = mock(KafkaTemplate.class);
        when(template.send("order-topic", id, "{}"))
                .thenThrow(new IllegalStateException("immediate"))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("async")))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("async")));

        new OutboxDispatcher(repository, template).dispatch();
        verify(template, times(3)).send("order-topic", id, "{}");
        assertEquals(1, repository.pendingIntents().size());

        var reopened = new OrderRepository(url);
        when(template.send("order-topic", id, "{}")).thenReturn(CompletableFuture.completedFuture(null));
        new OutboxDispatcher(reopened, template).dispatch();
        assertTrue(reopened.pendingIntents().isEmpty());
        assertNotNull(reopened.findById(id));
    }
}
