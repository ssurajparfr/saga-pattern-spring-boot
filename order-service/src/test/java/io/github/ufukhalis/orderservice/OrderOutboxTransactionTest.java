package io.github.ufukhalis.orderservice;

import io.github.ufukhalis.orderservice.model.OrderDTO;
import io.github.ufukhalis.orderservice.repository.OrderRepository;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class OrderOutboxTransactionTest {
    @Test
    void commitsAndRollsBackOrderAndIntentTogether() throws Exception {
        OrderRepository repository = TestDatabase.repository();
        OrderDTO order = new OrderDTO(UUID.randomUUID().toString(), "1", "2", 1,
                new BigDecimal("1.00"), "NEW", "order-service");

        assertThrows(IllegalStateException.class, () -> repository.createWithIntent(order, null, "{}"));
        assertNull(repository.findById(order.getOrderId()));
        assertTrue(repository.pendingIntents().isEmpty());
        repository.createWithIntent(order, "order-topic", "{}");
        assertNotNull(repository.findById(order.getOrderId()));
        var intent = repository.pendingIntents().get(0);
        assertEquals(order.getOrderId(), intent.correlationId());
        assertEquals(order.getOrderId(), intent.key());
        assertEquals("order-topic", intent.destination());
        assertEquals("{}", intent.payload());
    }
    @Test
    void finalDecisionAndIntentRollbackTogether() {
        var repository = TestDatabase.repository();
        var order = new OrderDTO(UUID.randomUUID().toString(), "1", "2", 1,
                new BigDecimal("1.00"), "NEW", "order-service");
        repository.create(order);
        order.setOrderStatus("COMPLETED");
        assertThrows(IllegalStateException.class, () -> repository.saveWithIntent(order, null, "{}"));
        assertEquals("NEW", repository.findById(order.getOrderId()).getOrderStatus());
        assertTrue(repository.pendingIntents().isEmpty());
        order.setOrderStatus("ACCEPT");
        order.setSourceService("inventory-service");
        repository.recordResponse(order, ignored -> "{}");
        order.setOrderStatus("ACCEPT");
        order.setSourceService("payment-service");
        repository.recordResponse(order, ignored -> "{}");
        assertEquals("COMPLETED", repository.findById(order.getOrderId()).getOrderStatus());
        assertEquals(order.getOrderId(), repository.pendingIntents().get(0).correlationId());
    }

}
