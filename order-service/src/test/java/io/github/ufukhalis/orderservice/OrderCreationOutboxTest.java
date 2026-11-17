package io.github.ufukhalis.orderservice;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ufukhalis.orderservice.model.CreateOrderRequest;
import io.github.ufukhalis.orderservice.repository.OrderRepository;
import io.github.ufukhalis.orderservice.service.OrderService;
import io.github.ufukhalis.orderservice.service.OutboxDispatcher;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.kafka.core.KafkaTemplate;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

class OrderCreationOutboxTest {
    @Test
    void creationRetainsFailedPublicationAndCanDeliverAfterReopen(@TempDir Path directory) throws Exception {
        String url = "jdbc:h2:file:" + directory.resolve("orders");
        var repository = new OrderRepository(url);
        @SuppressWarnings("unchecked") KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        when(kafka.send(anyString(), anyString(), anyString()))
                .thenThrow(new IllegalStateException("immediate"))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("async")))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("async")));
        var mapper = new ObjectMapper();
        new OrderService(repository, kafka, mapper).createOrder(new CreateOrderRequest("user", "product", new BigDecimal("1.00"), 1));

        assertEquals(1, repository.findAll().size());
        var intent = repository.pendingIntents().get(0);
        assertEquals(repository.findAll().get(0).getOrderId(), intent.correlationId());
        assertEquals(intent.correlationId(), mapper.readTree(intent.payload()).get("orderId").asText());
        verify(kafka, timeout(5000).times(3)).send(anyString(), anyString(), anyString());

        var reopened = new OrderRepository(url);
        doReturn(CompletableFuture.completedFuture(null)).when(kafka).send(anyString(), anyString(), anyString());
        new OutboxDispatcher(reopened, kafka).dispatch();
        assertTrue(reopened.pendingIntents().isEmpty());
    }
    @Test
    void creationDoesNotWaitForBlockedDelivery() throws Exception {
        var repository = new OrderRepository("jdbc:h2:mem:" + java.util.UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        @SuppressWarnings("unchecked") KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        when(kafka.send(anyString(), anyString(), anyString())).thenAnswer(call -> {
            entered.countDown();
            assertTrue(release.await(5, java.util.concurrent.TimeUnit.SECONDS));
            return CompletableFuture.completedFuture(null);
        });
        var service = new OrderService(repository, kafka, new ObjectMapper());
        try {
            service.createOrder(new CreateOrderRequest("user", "product", new BigDecimal("1.00"), 1));
            assertTrue(entered.await(5, java.util.concurrent.TimeUnit.SECONDS));
            var future = CompletableFuture.runAsync(() -> service.createOrder(new CreateOrderRequest("user", "product", new BigDecimal("2.00"), 1)));
            future.get(2, java.util.concurrent.TimeUnit.SECONDS);
            assertEquals(2, repository.findAll().size());
        } finally {
            release.countDown();
        }
        verify(kafka, timeout(5000).times(2)).send(anyString(), anyString(), anyString());
    }

    @Test
    void failedPostCommitReadKeepsCreatedOrderAndIntent() {
        var repository = spy(new OrderRepository("jdbc:h2:mem:" + java.util.UUID.randomUUID() + ";DB_CLOSE_DELAY=-1"));
        doThrow(new IllegalStateException("private details")).doCallRealMethod().when(repository).pendingBatch(anyLong(), anyInt());
        @SuppressWarnings("unchecked") KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        var service = new OrderService(repository, kafka, new ObjectMapper());
        service.createOrder(new CreateOrderRequest("user", "product", new BigDecimal("1.00"), 1));
        verify(repository, timeout(5000)).pendingBatch(anyLong(), anyInt());
        assertEquals(1, repository.findAll().size());
        assertEquals(1, repository.pendingIntents().size());
        verifyNoInteractions(kafka);
        when(kafka.send(anyString(), anyString(), anyString())).thenReturn(CompletableFuture.completedFuture(null));
        service.recoverPending();
        assertTrue(repository.pendingIntents().isEmpty());
    }
}
