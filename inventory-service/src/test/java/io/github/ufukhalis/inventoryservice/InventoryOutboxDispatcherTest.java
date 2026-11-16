package io.github.ufukhalis.inventoryservice;

import io.github.ufukhalis.inventoryservice.repository.InventoryRepository;
import io.github.ufukhalis.inventoryservice.service.OutboxDispatcher;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.kafka.core.KafkaTemplate;
import java.nio.file.Path;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class InventoryOutboxDispatcherTest {
    @Test
    void retainsFailuresAndDeliversAfterReopen(@TempDir Path directory) {
        String url = "jdbc:h2:file:" + directory.resolve("store");
        var repository = new InventoryRepository(url);
        String id = UUID.randomUUID().toString();
        repository.reserveWithIntent("1", 1, id, "order-result-topic", accepted -> "{}");
        @SuppressWarnings("unchecked") KafkaTemplate<String, String> template = mock(KafkaTemplate.class);
        when(template.send("order-result-topic", id, "{}"))
                .thenThrow(new IllegalStateException("immediate"))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("async")))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("async")));
        new OutboxDispatcher(repository, template).dispatch();
        verify(template, times(3)).send("order-result-topic", id, "{}");
        assertEquals(1, repository.pendingIntents().size());
        var reopened = new InventoryRepository(url);
        when(template.send("order-result-topic", id, "{}")).thenReturn(CompletableFuture.completedFuture(null));
        new OutboxDispatcher(reopened, template).dispatch();
        assertTrue(reopened.pendingIntents().isEmpty());
    }
}
