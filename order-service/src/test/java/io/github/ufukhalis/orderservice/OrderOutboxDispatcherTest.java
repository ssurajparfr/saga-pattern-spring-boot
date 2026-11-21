package io.github.ufukhalis.orderservice;

import io.github.ufukhalis.orderservice.model.OrderDTO;
import io.github.ufukhalis.orderservice.repository.OrderRepository;
import io.github.ufukhalis.orderservice.service.OutboxDispatcher;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;

import java.math.BigDecimal;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class OrderOutboxDispatcherTest {
    @Test
    void interruptedSenderLeavesIntentForAnotherDispatcher() throws Exception {
        String schema = TestDatabase.schema();
        var repository = TestDatabase.repository(schema);
        var order = new OrderDTO("one", "1", "2", 1, new BigDecimal("1.00"), "NEW", "order-service");
        repository.createWithIntent(order, "order-topic", "initial");
        order.setOrderStatus("REJECT");
        order.setSourceService("payment-service");
        repository.recordResponse(order, ignored -> "final");
        @SuppressWarnings("unchecked") KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        var started = new CountDownLatch(1);
        var stalled = new CompletableFuture<org.springframework.kafka.support.SendResult<String, String>>();
        when(kafka.send("order-topic", "one", "initial")).thenAnswer(invocation -> {
            started.countDown();
            return stalled;
        }).thenReturn(CompletableFuture.completedFuture(null));
        when(kafka.send("order-topic", "one", "final")).thenReturn(CompletableFuture.completedFuture(null));
        var executor = Executors.newSingleThreadExecutor();
        try {
            var running = executor.submit(() -> new OutboxDispatcher(repository, kafka).dispatch());
            assertTrue(started.await(3, TimeUnit.SECONDS));
            var recovered = new OutboxDispatcher(TestDatabase.repository(schema), kafka);
            recovered.dispatch();
            verify(kafka, never()).send("order-topic", "one", "final");
            running.cancel(true);
            executor.shutdown();
            assertTrue(executor.awaitTermination(3, TimeUnit.SECONDS));
            assertEquals(2, repository.pendingIntents().size());
            recovered.dispatch();
            verify(kafka, times(2)).send("order-topic", "one", "initial");
            verify(kafka, never()).send("order-topic", "one", "final");
            recovered.dispatch();
            verify(kafka).send("order-topic", "one", "final");
            assertTrue(repository.pendingIntents().isEmpty());
            stalled.complete(null);
        } finally {
            stalled.complete(null);
            executor.shutdownNow();
        }
    }

    @Test
    void acknowledgementRecordingFailureRecoversWithoutOvertaking() {
        String schema = TestDatabase.schema();
        var repository = spy(TestDatabase.repository(schema));
        var order = new OrderDTO("one", "1", "2", 1, new BigDecimal("1.00"), "NEW", "order-service");
        repository.createWithIntent(order, "order-topic", "initial");
        order.setOrderStatus("REJECT");
        order.setSourceService("payment-service");
        repository.recordResponse(order, ignored -> "final");
        doThrow(new IllegalStateException("injected acknowledgement failure"))
                .doCallRealMethod().when(repository).removeIntent(anyLong());
        @SuppressWarnings("unchecked") KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        when(kafka.send(anyString(), anyString(), anyString())).thenReturn(CompletableFuture.completedFuture(null));

        new OutboxDispatcher(repository, kafka).dispatch();
        verify(kafka).send("order-topic", "one", "initial");
        verify(kafka, never()).send("order-topic", "one", "final");
        assertEquals(2, repository.pendingIntents().size());

        var recovered = new OutboxDispatcher(TestDatabase.repository(schema), kafka);
        recovered.dispatch();
        verify(kafka, times(2)).send("order-topic", "one", "initial");
        verify(kafka, never()).send("order-topic", "one", "final");
        recovered.dispatch();
        verify(kafka).send("order-topic", "one", "final");
        assertTrue(repository.pendingIntents().isEmpty());
    }
    @Test
    void competingInstancesDoNotOvertakeUnacknowledgedIntent() throws Exception {
        String schema = TestDatabase.schema();
        var first = TestDatabase.repository(schema);
        var second = TestDatabase.repository(schema);
        var order = new OrderDTO("one", "1", "2", 1, new BigDecimal("1.00"), "NEW", "order-service");
        first.createWithIntent(order, "order-topic", "initial");
        order.setOrderStatus("REJECT");
        order.setSourceService("payment-service");
        first.recordResponse(order, ignored -> "final");
        first.createWithIntent(new OrderDTO("two", "1", "2", 1, new BigDecimal("1.00"), "NEW", "order-service"), "order-topic", "other");
        @SuppressWarnings("unchecked") KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        var started = new CountDownLatch(1);
        var ack = new CompletableFuture<org.springframework.kafka.support.SendResult<String, String>>();
        when(kafka.send("order-topic", "one", "initial")).thenAnswer(invocation -> { started.countDown(); return ack; });
        when(kafka.send("order-topic", "one", "final")).thenReturn(CompletableFuture.completedFuture(null));
        when(kafka.send("order-topic", "two", "other")).thenReturn(CompletableFuture.completedFuture(null));
        var executor = Executors.newSingleThreadExecutor();
        try {
            var running = executor.submit(() -> new OutboxDispatcher(first, kafka).dispatch());
            assertTrue(started.await(3, TimeUnit.SECONDS));
            var competitor = new OutboxDispatcher(second, kafka);
            competitor.dispatch();
            verify(kafka, never()).send("order-topic", "one", "final");
            verify(kafka).send("order-topic", "two", "other");
            ack.complete(null);
            running.get(3, TimeUnit.SECONDS);
            competitor.dispatch();
            competitor.dispatch();
            verify(kafka).send("order-topic", "one", "final");
            assertTrue(first.pendingIntents().isEmpty());
        } finally {
            ack.complete(null);
            executor.shutdownNow();
        }
    }
    @Test
    void retainsImmediateAndAsyncFailuresAndDeliversAfterReopen() {
        String schema = TestDatabase.schema();
        var repository = TestDatabase.repository(schema);
        String id = UUID.randomUUID().toString();
        repository.createWithIntent(new OrderDTO(id, "1", "2", 1, new BigDecimal("1.00"),
                "NEW", "order-service"), "order-topic", "{}");
        @SuppressWarnings("unchecked") KafkaTemplate<String, String> template = mock(KafkaTemplate.class);
        when(template.send("order-topic", id, "{}"))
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
        verify(template, times(3)).send("order-topic", id, "{}");
        assertEquals(1, repository.pendingIntents().size());

        var reopened = TestDatabase.repository(schema);
        when(template.send("order-topic", id, "{}")).thenReturn(CompletableFuture.completedFuture(null));
        new OutboxDispatcher(reopened, template).dispatch();
        assertTrue(reopened.pendingIntents().isEmpty());
        assertNotNull(reopened.findById(id));
    }
    @Test
    void preservesOrderAcrossExhaustionAndLaterRecovery() {
        var repository = TestDatabase.repository();
        String id = UUID.randomUUID().toString();
        var order = new OrderDTO(id, "1", "2", 1, new BigDecimal("1.00"), "NEW", "order-service");
        repository.createWithIntent(order, "order-topic", "NEW");
        order.setOrderStatus("REJECT");
        order.setSourceService("payment-service");
        repository.recordResponse(order, ignored -> "ROLLBACK");
        @SuppressWarnings("unchecked") KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        when(kafka.send("order-topic", id, "NEW")).thenReturn(CompletableFuture.failedFuture(new RuntimeException()));
        var dispatcher = new OutboxDispatcher(repository, kafka);
        dispatcher.dispatch();
        verify(kafka, times(3)).send("order-topic", id, "NEW");
        verify(kafka, never()).send("order-topic", id, "ROLLBACK");
        assertEquals(2, repository.pendingIntents().size());
        when(kafka.send(anyString(), anyString(), anyString())).thenReturn(CompletableFuture.completedFuture(null));
        dispatcher.dispatch();
        dispatcher.dispatch();
        var calls = inOrder(kafka);
        calls.verify(kafka, times(4)).send("order-topic", id, "NEW");
        calls.verify(kafka).send("order-topic", id, "ROLLBACK");
        assertTrue(repository.pendingIntents().isEmpty());
    }
}
