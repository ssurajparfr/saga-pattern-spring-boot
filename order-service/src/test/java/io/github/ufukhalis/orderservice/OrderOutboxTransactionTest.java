package io.github.ufukhalis.orderservice;

import io.github.ufukhalis.orderservice.model.OrderDTO;
import io.github.ufukhalis.orderservice.repository.OrderRepository;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.sql.DriverManager;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class OrderOutboxTransactionTest {
    @Test
    void commitsAndRollsBackOrderAndIntentTogether() throws Exception {
        String url = "jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1";
        OrderRepository repository = new OrderRepository(url);
        OrderDTO order = new OrderDTO(UUID.randomUUID().toString(), "1", "2", 1,
                new BigDecimal("1.00"), "NEW", "order-service");

        assertThrows(IllegalStateException.class, () -> repository.createWithIntent(order, null, "{}"));
        assertNull(repository.findById(order.getOrderId()));
        try (var connection = DriverManager.getConnection(url, "sa", "");
             var statement = connection.createStatement();
             var rows = statement.executeQuery("SELECT COUNT(*) FROM outbox")) {
            assertTrue(rows.next());
            assertEquals(0, rows.getInt(1));
        }

        repository.createWithIntent(order, "order-topic", "{}");
        assertNotNull(repository.findById(order.getOrderId()));
        try (var connection = DriverManager.getConnection(url, "sa", "");
             var statement = connection.createStatement();
             var rows = statement.executeQuery("SELECT * FROM outbox")) {
            assertTrue(rows.next());
            assertEquals(order.getOrderId(), rows.getString("correlation_id"));
            assertEquals(order.getOrderId(), rows.getString("message_key"));
            assertEquals("order-topic", rows.getString("destination"));
            assertEquals("{}", rows.getString("payload"));
            assertFalse(rows.next());
        }
    }
    @Test
    void finalDecisionAndIntentRollbackTogether() {
        var repository = new OrderRepository("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        var order = new OrderDTO(UUID.randomUUID().toString(), "1", "2", 1,
                new BigDecimal("1.00"), "NEW", "order-service");
        repository.create(order);
        order.setOrderStatus("COMPLETED");
        assertThrows(IllegalStateException.class, () -> repository.saveWithIntent(order, null, "{}"));
        assertEquals("NEW", repository.findById(order.getOrderId()).getOrderStatus());
        assertTrue(repository.pendingIntents().isEmpty());
        repository.saveWithIntent(order, "order-topic", "{}");
        assertEquals("COMPLETED", repository.findById(order.getOrderId()).getOrderStatus());
        assertEquals(order.getOrderId(), repository.pendingIntents().get(0).correlationId());
    }

}
