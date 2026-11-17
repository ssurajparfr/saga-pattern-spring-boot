package io.github.ufukhalis.orderservice;

import io.github.ufukhalis.orderservice.repository.OrderRepository;
import io.github.ufukhalis.orderservice.service.OutboxDispatcher;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;

import java.sql.DriverManager;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class BoundedRecoveryTest {
    @Test void boundedCyclesRotatePastFailuresAndPreservePerOrderSequence() throws Exception {
        String url = "jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1";
        var repository = new OrderRepository(url);
        try (var connection = DriverManager.getConnection(url, "sa", "");
             var insert = connection.prepareStatement("INSERT INTO outbox (correlation_id,destination,message_key,payload) VALUES (?,?,?,?)")) {
            for (int i = 0; i < 102; i++) {
                String id = i == 101 ? "id-0" : "id-" + i;
                insert.setString(1, id); insert.setString(2, "topic");
                insert.setString(3, id); insert.setString(4, "payload-" + i);
                insert.executeUpdate();
            }
        }
        @SuppressWarnings("unchecked") KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        when(kafka.send(anyString(), anyString(), anyString())).thenReturn(CompletableFuture.completedFuture(null));
        when(kafka.send("topic", "id-0", "payload-0")).thenReturn(CompletableFuture.failedFuture(new IllegalStateException()));
        var dispatcher = new OutboxDispatcher(repository, kafka);
        dispatcher.dispatch();
        verify(kafka, times(102)).send(anyString(), anyString(), anyString());
        verify(kafka, never()).send("topic", "id-100", "payload-100");
        dispatcher.dispatch();
        verify(kafka).send("topic", "id-100", "payload-100");
        verify(kafka, never()).send("topic", "id-0", "payload-101");
        when(kafka.send("topic", "id-0", "payload-0")).thenReturn(CompletableFuture.completedFuture(null));
        dispatcher.dispatch();
        dispatcher.dispatch();
        assertTrue(repository.pendingIntents().isEmpty());
        var ordered = inOrder(kafka);
        ordered.verify(kafka, times(4)).send("topic", "id-0", "payload-0");
        ordered.verify(kafka).send("topic", "id-0", "payload-101");
    }
    @Test void coordinatorDoesNotWaitBehindSlowRecovery() throws Exception {
        String url = "jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1";
        var repository = new OrderRepository(url);
        try (var connection = DriverManager.getConnection(url, "sa", ""); var statement = connection.createStatement()) {
            statement.execute("INSERT INTO outbox (correlation_id,destination,message_key,payload) VALUES ('backlog','topic','backlog','payload')");
        }
        @SuppressWarnings("unchecked") KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        when(kafka.send(anyString(), anyString(), anyString())).thenAnswer(call -> {
            entered.countDown(); release.await(); return CompletableFuture.completedFuture(null);
        });
        var mapper = new com.fasterxml.jackson.databind.ObjectMapper();
        var service = new io.github.ufukhalis.orderservice.service.OrderService(repository, kafka, mapper);
        var listener = new io.github.ufukhalis.orderservice.consumer.KafkaConsumer(kafka, repository, mapper, service,
                new io.github.ufukhalis.orderservice.consumer.DeadLetterHandler(kafka, mapper));
        var order = new io.github.ufukhalis.orderservice.model.OrderDTO("11111111-1111-4111-8111-111111111111", "0", "0", 1, new java.math.BigDecimal("1.00"), "NEW", "order-service");
        repository.create(order);
        order.setOrderStatus("REJECT"); order.setSourceService("payment-service");
        String event = mapper.writeValueAsString(order);
        var recovery = CompletableFuture.runAsync(service::recoverPending);
        try {
            assertTrue(entered.await(5, java.util.concurrent.TimeUnit.SECONDS));
            CompletableFuture.runAsync(() -> listener.onOrderResultEventReceived(event)).get(2, java.util.concurrent.TimeUnit.SECONDS);
            assertEquals("CANCELLED", repository.findById(order.getOrderId()).getOrderStatus());
            assertEquals(2, repository.pendingIntents().size());
        } finally { release.countDown(); recovery.get(5, java.util.concurrent.TimeUnit.SECONDS); }
    }
}
