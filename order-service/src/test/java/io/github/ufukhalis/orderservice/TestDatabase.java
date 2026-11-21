package io.github.ufukhalis.orderservice;

import io.github.ufukhalis.orderservice.repository.OrderRepository;
import org.flywaydb.core.Flyway;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;

import java.util.UUID;

final class TestDatabase {
    private static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:17");
    static { POSTGRES.start(); }

    static OrderRepository repository() {
        return repository(schema());
    }

    static String schema() {
        return "test_" + UUID.randomUUID().toString().replace("-", "");
    }

    static String url(String schema) { return POSTGRES.getJdbcUrl() + "&currentSchema=" + schema; }
    static String username() { return POSTGRES.getUsername(); }
    static String password() { return POSTGRES.getPassword(); }

    static OrderRepository repository(String schema) {
        var source = new DriverManagerDataSource(url(schema),
                POSTGRES.getUsername(), POSTGRES.getPassword());
        Flyway.configure().dataSource(source).schemas(schema).load().migrate();
        return new OrderRepository(new JdbcTemplate(source), new TransactionTemplate(new DataSourceTransactionManager(source)));
    }
}
