package io.github.ufukhalis.orderservice;

import io.github.ufukhalis.orderservice.model.OrderDTO;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class DurableResponseTest {
    @Test
    void intermediateFailureRollsBackResponseAndRetrySucceeds() {
        var repository = spy(TestDatabase.repository());
        repository.create(order("NEW", "order-service"));
        doThrow(new IllegalStateException("injected failure")).doCallRealMethod().when(repository).save(any());
        assertThatThrownBy(() -> repository.recordResponse(order("ACCEPT", "inventory-service"), ignored -> "unused"))
                .isInstanceOf(IllegalStateException.class);
        assertThat(repository.findById("order").getOrderStatus()).isEqualTo("NEW");
        assertThat(repository.responsesFor("order")).isEmpty();
        assertThat(repository.pendingIntents()).isEmpty();
        repository.recordResponse(order("ACCEPT", "inventory-service"), ignored -> "unused");
        assertThat(repository.findById("order").getOrderStatus()).isEqualTo("WAITING");
        assertThat(repository.responsesFor("order")).containsEntry("inventory-service", "ACCEPT");
        repository.recordResponse(order("ACCEPT", "payment-service"), ignored -> "completed");
        assertThat(repository.findById("order").getOrderStatus()).isEqualTo("COMPLETED");
        assertThat(repository.pendingIntents()).hasSize(1);
    }

    private static OrderDTO order(String status, String source) {
        return new OrderDTO("order", "user", "product", 1, new BigDecimal("10.00"), status, source);
    }

    @Test
    void repositoryWritePathsCannotReplaceFinalDecision() throws Exception {
        String schema = TestDatabase.schema();
        var first = TestDatabase.repository(schema);
        var second = TestDatabase.repository(schema);
        assertThatThrownBy(() -> first.save(order("COMPLETED", "order-service")))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> first.saveWithIntent(order("COMPLETED", "order-service"), "order-topic", "final"))
                .isInstanceOf(IllegalStateException.class);
        first.create(order("NEW", "order-service"));
        for (String status : new String[] {"ROLLBACK", "REJECT", "ACCEPT"}) {
            assertThatThrownBy(() -> first.save(order(status, "order-service")))
                    .isInstanceOf(IllegalStateException.class);
        }
        assertThat(first.findById("order").getOrderStatus()).isEqualTo("NEW");
        assertThatThrownBy(() -> first.saveWithIntent(order("NEW", "order-service"), "order-topic", "extra"))
                .isInstanceOf(IllegalStateException.class);
        assertThat(first.pendingIntents()).isEmpty();
        var start = new CountDownLatch(1);
        var executor = Executors.newFixedThreadPool(2);
        try {
            var a = executor.submit(() -> finalizeOrder(first, "COMPLETED", start));
            var b = executor.submit(() -> finalizeOrder(second, "CANCELLED", start));
            start.countDown();
            assertThat(a.get() ^ b.get()).isTrue();
            assertThat(first.pendingIntents()).hasSize(1);
            assertThat(first.responsesFor("order")).hasSize(1).containsValue("REJECT");
            String decision = first.findById("order").getOrderStatus();
            assertThat(decision).isIn("COMPLETED", "CANCELLED");
            assertThatThrownBy(() -> second.save(order("NEW", "order-service")))
                    .isInstanceOf(IllegalStateException.class);
            assertThat(first.findById("order").getOrderStatus()).isEqualTo(decision);
            assertThat(first.pendingIntents()).hasSize(1);
        } finally {
            executor.shutdownNow();
        }
    }

    private static boolean finalizeOrder(io.github.ufukhalis.orderservice.repository.OrderRepository repository,
                                         String status, CountDownLatch start) throws InterruptedException {
        start.await();
        return repository.recordResponse(order("REJECT", status.equals("COMPLETED") ? "inventory-service" : "payment-service"), ignored -> status);
    }

    @Test
    void unbackedFinalizationIsRejected() {
        var repository = TestDatabase.repository();
        repository.create(order("NEW", "order-service"));
        assertThatThrownBy(() -> repository.saveWithIntent(order("COMPLETED", "order-service"), "order-topic", "final"))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> repository.saveWithIntent(order("CANCELLED", "order-service"), "order-topic", "final"))
                .isInstanceOf(IllegalStateException.class);
        assertThat(repository.findById("order").getOrderStatus()).isEqualTo("NEW");
        assertThat(repository.responsesFor("order")).isEmpty();
        assertThat(repository.pendingIntents()).isEmpty();
    }

    @Test
    void independentRepositoriesConcurrentlyRecordDistinctResponses() throws Exception {
        String schema = TestDatabase.schema();
        var first = TestDatabase.repository(schema);
        var second = TestDatabase.repository(schema);
        first.create(order("NEW", "order-service"));
        var start = new CountDownLatch(1);
        var executor = Executors.newFixedThreadPool(2);
        try {
            var inventory = executor.submit(() -> {
                start.await();
                return first.recordResponse(order("ACCEPT", "inventory-service"), ignored -> "completed");
            });
            var payment = executor.submit(() -> {
                start.await();
                return second.recordResponse(order("ACCEPT", "payment-service"), ignored -> "completed");
            });
            start.countDown();
            assertThat(inventory.get() ^ payment.get()).isTrue();
            assertThat(first.findById("order").getOrderStatus()).isEqualTo("COMPLETED");
            assertThat(first.responsesFor("order")).hasSize(2);
            assertThat(first.pendingIntents()).hasSize(1);
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void finalSerializationFailureRollsBackAndRestartCanRetry() {
        String schema = TestDatabase.schema();
        var first = TestDatabase.repository(schema);
        first.create(order("NEW", "order-service"));
        first.recordResponse(order("ACCEPT", "inventory-service"), ignored -> "unused");
        var restarted = TestDatabase.repository(schema);
        assertThatThrownBy(() -> restarted.recordResponse(order("ACCEPT", "payment-service"), ignored -> {
            throw new IllegalStateException("injected failure");
        })).isInstanceOf(IllegalStateException.class);
        assertThat(first.findById("order").getOrderStatus()).isEqualTo("WAITING");
        assertThat(first.responsesFor("order")).containsOnlyKeys("inventory-service");
        assertThat(first.pendingIntents()).isEmpty();
        assertThat(restarted.recordResponse(order("ACCEPT", "payment-service"), ignored -> "completed")).isTrue();
        assertThat(first.findById("order").getOrderStatus()).isEqualTo("COMPLETED");
        assertThat(first.pendingIntents()).hasSize(1);
    }
}
