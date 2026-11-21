package io.github.ufukhalis.orderservice;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import static org.assertj.core.api.Assertions.assertThat;

class SchemaUpgradeTest {
    @Test
    void existingOrderAndIntentSurviveUpgrade() {
        String schema = TestDatabase.schema();
        var source = new DriverManagerDataSource(TestDatabase.url(schema), TestDatabase.username(), TestDatabase.password());
        Flyway.configure().dataSource(source).schemas(schema).target("1").load().migrate();
        var jdbc = new JdbcTemplate(source);
        jdbc.update("INSERT INTO orders VALUES (?, ?, ?, ?, ?, ?, ?)", "order", "user", "product", 1, 10, "NEW", "order-service");
        jdbc.update("INSERT INTO outbox (correlation_id, destination, message_key, payload) VALUES (?, ?, ?, ?)",
                "order", "order-topic", "order", "initial");
        var repository = TestDatabase.repository(schema);
        assertThat(repository.findById("order").getOrderStatus()).isEqualTo("NEW");
        assertThat(repository.pendingIntents()).singleElement().satisfies(intent -> {
            assertThat(intent.correlationId()).isEqualTo("order");
            assertThat(intent.payload()).isEqualTo("initial");
        });
        repository.recordResponse(new io.github.ufukhalis.orderservice.model.OrderDTO("order", "user", "product", 1,
                new java.math.BigDecimal("10.00"), "ACCEPT", "inventory-service"), ignored -> "final");
        assertThat(repository.responsesFor("order")).containsEntry("inventory-service", "ACCEPT");
        assertThat(repository.pendingIntents()).hasSize(1);
    }
}
