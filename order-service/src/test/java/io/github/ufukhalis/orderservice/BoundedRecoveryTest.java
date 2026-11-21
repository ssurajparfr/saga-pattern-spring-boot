package io.github.ufukhalis.orderservice;

import io.github.ufukhalis.orderservice.repository.OrderRepository;
import io.github.ufukhalis.orderservice.service.OutboxDispatcher;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class BoundedRecoveryTest {
    @Test void boundedCyclesRotatePastFailuresAndPreservePerOrderSequence() throws Exception {
        var repository = TestDatabase.repository();
        for (int i = 0; i < 102; i++) {
            String id = i == 101 ? "id-0" : "id-" + i;
            var order = new io.github.ufukhalis.orderservice.model.OrderDTO(id, "u", "p", 1,
                    new java.math.BigDecimal("1.00"), i == 101 ? "COMPLETED" : "NEW", "order-service");
            if (i == 101) {
                order.setOrderStatus("REJECT");
                order.setSourceService("payment-service");
                repository.recordResponse(order, ignored -> "payload-101");
            }
            else repository.createWithIntent(order, "order-topic", "payload-" + i);
        }
        @SuppressWarnings("unchecked") KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        when(kafka.send(anyString(), anyString(), anyString())).thenReturn(CompletableFuture.completedFuture(null));
        when(kafka.send("order-topic", "id-0", "payload-0")).thenReturn(CompletableFuture.failedFuture(new IllegalStateException()));
        var dispatcher = new OutboxDispatcher(repository, kafka);
        dispatcher.dispatch();
        verify(kafka, times(102)).send(anyString(), anyString(), anyString());
        verify(kafka, never()).send("order-topic", "id-100", "payload-100");
        dispatcher.dispatch();
        verify(kafka).send("order-topic", "id-100", "payload-100");
        verify(kafka, never()).send("order-topic", "id-0", "payload-101");
        when(kafka.send("order-topic", "id-0", "payload-0")).thenReturn(CompletableFuture.completedFuture(null));
        dispatcher.dispatch();
        dispatcher.dispatch();
        assertTrue(repository.pendingIntents().isEmpty());
        var ordered = inOrder(kafka);
        ordered.verify(kafka, times(4)).send("order-topic", "id-0", "payload-0");
        ordered.verify(kafka).send("order-topic", "id-0", "payload-101");
    }
    @Test void coordinatorDoesNotWaitBehindSlowRecovery() throws Exception {
        var repository = TestDatabase.repository();
        repository.createWithIntent(new io.github.ufukhalis.orderservice.model.OrderDTO("backlog", "u", "p", 1,
                new java.math.BigDecimal("1.00"), "NEW", "order-service"), "order-topic", "payload");
        @SuppressWarnings("unchecked") KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        when(kafka.send(anyString(), anyString(), anyString())).thenAnswer(call -> {
            entered.countDown(); release.await(); return CompletableFuture.completedFuture(null);
        });
        var mapper = new tools.jackson.databind.ObjectMapper();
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
