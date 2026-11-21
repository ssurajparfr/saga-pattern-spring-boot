package io.github.ufukhalis.orderservice;

import io.github.ufukhalis.orderservice.model.OrderDTO;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DurableResponseTest {
    private static OrderDTO order(String status, String source) {
        return new OrderDTO("order", "user", "product", 1, new BigDecimal("10.00"), status, source);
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
