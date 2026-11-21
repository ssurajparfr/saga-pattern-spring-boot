package io.github.ufukhalis.orderservice;

import tools.jackson.databind.ObjectMapper;
import io.github.ufukhalis.orderservice.consumer.KafkaConsumer;
import io.github.ufukhalis.orderservice.model.OrderDTO;
import io.github.ufukhalis.orderservice.repository.OrderRepository;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

class CoordinatorConcurrencyTest {
    @Test
    void independentCoordinatorsShareResponsesAcrossRestart() throws Exception {
        OrderRepository repository = TestDatabase.repository();
        @SuppressWarnings("unchecked") KafkaTemplate<String, String> template = mock(KafkaTemplate.class);
        when(template.send(anyString(), anyString(), anyString()))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("offline")));
        ObjectMapper mapper = new ObjectMapper();
        repository.create(order("NEW", "order-service"));
        new KafkaConsumer(template, repository, mapper).onOrderResultEventReceived(
                mapper.writeValueAsString(order("ACCEPT", "inventory-service")));
        var restarted = new KafkaConsumer(template, repository, mapper);
        restarted.onOrderResultEventReceived(mapper.writeValueAsString(order("REJECT", "inventory-service")));
        restarted.onOrderResultEventReceived(mapper.writeValueAsString(order("ACCEPT", "payment-service")));
        assertThat(repository.findById("11111111-1111-4111-8111-111111111111").getOrderStatus()).isEqualTo("COMPLETED");
        assertThat(restarted.responsesFor("11111111-1111-4111-8111-111111111111"))
                .containsEntry("inventory-service", "ACCEPT").hasSize(2);
        assertThat(repository.pendingIntents()).hasSize(1);
    }

    @Test
    void failedSavesDoNotRecordResponsesAndRetriesCompleteDecisions() throws Exception {
        for (String status : List.of("ACCEPT", "REJECT")) {
            OrderRepository repository = spy(TestDatabase.repository());
            @SuppressWarnings("unchecked") KafkaTemplate<String, String> template = mock(KafkaTemplate.class);
            when(template.send(anyString(), anyString(), anyString())).thenReturn(CompletableFuture.completedFuture(null));
            ObjectMapper mapper = new ObjectMapper();
            KafkaConsumer consumer = new KafkaConsumer(template, repository, mapper);
            repository.create(order("NEW", "order-service"));
            String message = mapper.writeValueAsString(order(status, "inventory-service"));
            if (status.equals("REJECT")) {
                doThrow(new IllegalStateException("transient save failure")).doCallRealMethod()
                        .when(repository).saveWithIntent(any(), anyString(), anyString());
            } else {
                doThrow(new IllegalStateException("transient save failure")).doCallRealMethod().when(repository).save(any());
            }

            consumer.onOrderResultEventReceived(message);
            assertThat(consumer.responsesFor("11111111-1111-4111-8111-111111111111")).containsEntry("inventory-service", status);
            assertThat(repository.findById("11111111-1111-4111-8111-111111111111").getOrderStatus()).isEqualTo(status.equals("REJECT") ? "CANCELLED" : "WAITING");
            if (status.equals("REJECT")) {
                verify(template, timeout(5000)).send(eq("order-topic"), eq("11111111-1111-4111-8111-111111111111"), anyString());
            } else {
                consumer.onOrderResultEventReceived(mapper.writeValueAsString(order("ACCEPT", "payment-service")));
                assertThat(repository.findById("11111111-1111-4111-8111-111111111111").getOrderStatus()).isEqualTo("COMPLETED");
                verify(template, timeout(5000)).send(eq("order-topic"), eq("11111111-1111-4111-8111-111111111111"), anyString());
            }
        }
    }

    @Test
    void malformedResultsDoNotChangeStateRecordResponsesOrPublish() throws Exception {
        OrderRepository repository = TestDatabase.repository();
        @SuppressWarnings("unchecked") KafkaTemplate<String, String> template = mock(KafkaTemplate.class);
        when(template.send(anyString(), anyString(), anyString())).thenReturn(CompletableFuture.completedFuture(null));
        ObjectMapper mapper = new ObjectMapper();
        KafkaConsumer consumer = new KafkaConsumer(template, repository, mapper);
        repository.create(order("NEW", "order-service"));
        String valid = mapper.writeValueAsString(order("ACCEPT", "inventory-service"));
        for (String invalid : List.of("{", valid.replace("\"productPrice\":10.00", "\"productPrice\":0.001"),
                valid.replace("\"productPrice\":10.00,", ""),
                valid.replace("\"productCount\":1", "\"productCount\":0"),
                valid.replace("\"productCount\":1", "\"productCount\":-1"),
                valid.replace("\"productCount\":1", "\"productCount\":1,\"productCount\":1"),
                valid.replace("\"productPrice\":10.00", "\"productPrice\":\"10.00\""))) {
            consumer.onOrderResultEventReceived(invalid);
            assertThat(repository.findById("11111111-1111-4111-8111-111111111111").getOrderStatus()).isEqualTo("NEW");
            assertThat(consumer.responsesFor("11111111-1111-4111-8111-111111111111")).isEmpty();
        }
        verify(template, times(7)).send(eq("order-dead-letter-topic"), anyString(), anyString());
        verify(template, never()).send(eq("order-topic"), anyString(), anyString());
        consumer.onOrderResultEventReceived(valid);
        assertThat(repository.findById("11111111-1111-4111-8111-111111111111").getOrderStatus()).isEqualTo("WAITING");
    }

    @Test
    void correlatedNewAndParticipantResultsProduceCorrelatedFinal() throws Exception {
        OrderRepository repository = TestDatabase.repository();
        @SuppressWarnings("unchecked") KafkaTemplate<String, String> template = mock(KafkaTemplate.class);
        when(template.send(anyString(), anyString(), anyString())).thenReturn(CompletableFuture.completedFuture(null));
        ObjectMapper mapper = new ObjectMapper();
        var initial = new OrderDTO("11111111-1111-4111-8111-111111111111", "0", "0", 1, new BigDecimal("0.10"), "NEW", "order-service");
        repository.createWithIntent(initial, "order-topic", mapper.writeValueAsString(initial));
        new io.github.ufukhalis.orderservice.service.OutboxDispatcher(repository, template).dispatch();
        var consumer = new KafkaConsumer(template, repository, mapper);
        consumer.onOrderResultEventReceived(mapper.writeValueAsString(new OrderDTO(initial.getOrderId(), "0", "0", 1, new BigDecimal("0.10"), "ACCEPT", "inventory-service")));
        consumer.onOrderResultEventReceived(mapper.writeValueAsString(new OrderDTO(initial.getOrderId(), "0", "0", 1, new BigDecimal("0.10"), "ACCEPT", "payment-service")));
        var payloads = org.mockito.ArgumentCaptor.forClass(String.class);
        verify(template, timeout(5000).times(2)).send(eq("order-topic"), eq(initial.getOrderId()), payloads.capture());
        assertThat(mapper.readTree(payloads.getAllValues().get(0)).get("orderId").asText()).isEqualTo(initial.getOrderId());
        assertThat(mapper.readTree(payloads.getAllValues().get(0)).get("orderStatus").asText()).isEqualTo("NEW");
        assertThat(mapper.readTree(payloads.getAllValues().get(1)).get("orderId").asText()).isEqualTo(initial.getOrderId());
        assertThat(mapper.readTree(payloads.getAllValues().get(1)).get("orderStatus").asText()).isEqualTo("COMPLETED");
    }

    @Test
    void finalEventsRetainImmediateAndAsyncFailures() throws Exception {
        for (String result : List.of("REJECT", "ACCEPT")) {
            var repository = TestDatabase.repository();
            @SuppressWarnings("unchecked") KafkaTemplate<String, String> template = mock(KafkaTemplate.class);
            when(template.send(anyString(), anyString(), anyString()))
                    .thenThrow(new IllegalStateException("immediate"))
                    .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("async")))
                    .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("async")));
            var mapper = new ObjectMapper();
            var consumer = new KafkaConsumer(template, repository, mapper);
            repository.create(order("NEW", "order-service"));
            if (result.equals("ACCEPT")) consumer.onOrderResultEventReceived(mapper.writeValueAsString(order("ACCEPT", "inventory-service")));
            consumer.onOrderResultEventReceived(mapper.writeValueAsString(order(result, "payment-service")));
            assertThat(repository.pendingIntents()).hasSize(1);
            assertThat(repository.pendingIntents().get(0).correlationId()).isEqualTo("11111111-1111-4111-8111-111111111111");
            verify(template, timeout(5000).times(3)).send(eq("order-topic"), eq("11111111-1111-4111-8111-111111111111"), anyString());
            doReturn(CompletableFuture.completedFuture(null)).when(template).send(anyString(), anyString(), anyString());
            new io.github.ufukhalis.orderservice.service.OrderService(repository, template, mapper).recoverPending();
            assertThat(repository.pendingIntents()).isEmpty();
        }
    }

    @Test
    void simultaneousResultsHaveOneTerminalDecision() throws Exception {
        OrderRepository repository = TestDatabase.repository();
        @SuppressWarnings("unchecked") KafkaTemplate<String, String> template = mock(KafkaTemplate.class);
        when(template.send(anyString(), anyString(), anyString())).thenReturn(CompletableFuture.completedFuture(null));
        ObjectMapper mapper = new ObjectMapper();
        KafkaConsumer consumer = new KafkaConsumer(template, repository, mapper);
        repository.save(order("NEW", "order-service"));
        String inventory = mapper.writeValueAsString(order("ACCEPT", "inventory-service"));
        String payment = mapper.writeValueAsString(order("ACCEPT", "payment-service"));
        race(consumer, inventory, inventory);
        assertThat(repository.findById("11111111-1111-4111-8111-111111111111").getOrderStatus()).isEqualTo("WAITING");
        assertThat(consumer.responsesFor("11111111-1111-4111-8111-111111111111")).isEqualTo(Map.of("inventory-service", "ACCEPT"));
        verify(template, never()).send(anyString(), anyString(), anyString());
        race(consumer, payment, payment);
        assertThat(repository.findById("11111111-1111-4111-8111-111111111111").getOrderStatus()).isEqualTo("COMPLETED");
        assertThat(consumer.responsesFor("11111111-1111-4111-8111-111111111111")).hasSize(2);
        verify(template, timeout(5000).times(1)).send(eq("order-topic"), eq("11111111-1111-4111-8111-111111111111"), anyString());
    }

    private static OrderDTO order(String status, String source) {
        return new OrderDTO("11111111-1111-4111-8111-111111111111", "user", "product", 1, new BigDecimal("10.00"), status, source);
    }

    private static void race(KafkaConsumer consumer, String first, String second) throws Exception {
        var executor = Executors.newFixedThreadPool(2);
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        try {
            List<Future<?>> tasks = List.of(executor.submit(() -> deliver(consumer, first, ready, start)),
                    executor.submit(() -> deliver(consumer, second, ready, start)));
            ready.await();
            start.countDown();
            for (Future<?> task : tasks) task.get();
        } finally {
            executor.shutdownNow();
        }
    }

    private static void deliver(KafkaConsumer consumer, String message, CountDownLatch ready, CountDownLatch start) {
        ready.countDown();
        try {
            start.await();
            consumer.onOrderResultEventReceived(message);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
