package io.github.ufukhalis.paymentservice;

import io.github.ufukhalis.paymentservice.repository.PaymentRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.sql.DriverManager;
import java.util.concurrent.Executors;

import static org.junit.jupiter.api.Assertions.*;

class PaymentRepositoryTest {
    @TempDir Path directory;

    @Test void competingReservationsAndFailedWrites() throws Exception {
        String url = "jdbc:h2:file:" + directory.resolve("payments");
        var repository = new PaymentRepository(url);
        try (var pool = Executors.newFixedThreadPool(2)) {
            var first = pool.submit(() -> repository.reserve("0", new java.math.BigDecimal("80.00")));
            var second = pool.submit(() -> repository.reserve("0", new java.math.BigDecimal("80.00")));
            assertNotEquals(first.get(), second.get());
        }
        assertState(url, 20, 80);
        try (var connection = DriverManager.getConnection(url, "sa", ""); var statement = connection.createStatement()) {
            statement.execute("ALTER TABLE payments ADD CONSTRAINT no_change CHECK (user_id <> '0' OR (available = 20 AND reserved = 80))");
        }
        assertThrows(IllegalStateException.class, () -> repository.reserve("0", new java.math.BigDecimal("1.00")));
        assertThrows(IllegalStateException.class, () -> repository.complete("0", new java.math.BigDecimal("1.00")));
        assertThrows(IllegalStateException.class, () -> repository.rollback("0", new java.math.BigDecimal("1.00")));
        assertState(url, 20, 80);
        new PaymentRepository(url);
        assertState(url, 20, 80);
    }

    @Test void concurrentInitializationAndFinalizations() throws Exception {
        String url = "jdbc:h2:file:" + directory.resolve("concurrent");
        // Create the table before racing the idempotent seed inserts.
        try (var connection = DriverManager.getConnection(url, "sa", ""); var statement = connection.createStatement()) {
            statement.execute("CREATE TABLE payments (user_id VARCHAR PRIMARY KEY, name VARCHAR NOT NULL, available DECIMAL(30,2) NOT NULL, reserved DECIMAL(30,2) NOT NULL)");
        }
        try (var pool = Executors.newFixedThreadPool(2)) {
            var first = pool.submit(() -> new PaymentRepository(url));
            var second = pool.submit(() -> new PaymentRepository(url));
            first.get();
            second.get();
        }
        try (var connection = DriverManager.getConnection(url, "sa", ""); var statement = connection.createStatement(); var rows = statement.executeQuery("SELECT COUNT(*) FROM payments")) {
            assertTrue(rows.next());
            assertEquals(10, rows.getInt(1));
        }
        var repository = new PaymentRepository(url);
        assertTrue(repository.reserve("0", new java.math.BigDecimal("80.00")));
        try (var pool = Executors.newFixedThreadPool(2)) {
            var first = pool.submit(() -> repository.complete("0", new java.math.BigDecimal("20.00")));
            var second = pool.submit(() -> repository.rollback("0", new java.math.BigDecimal("20.00")));
            first.get();
            second.get();
        }
        assertDecimalState(url, "40.00", "40.00");
    }

    @Test void contextRestartRetainsSeedsAndContinuesProcessing() throws Exception {
        String url = "jdbc:h2:file:" + directory.resolve("restart");
        try (var context = context(url)) {
            var repository = context.getBean(PaymentRepository.class);
            assertTrue(repository.reserve("0", new java.math.BigDecimal("25.37")));
        }
        try (var context = context(url)) {
            try (var connection = DriverManager.getConnection(url, "sa", ""); var statement = connection.createStatement()) {
                try (var count = statement.executeQuery("SELECT COUNT(*) FROM payments")) {
                    assertTrue(count.next());
                    assertEquals(10, count.getInt(1));
                }
                try (var rows = statement.executeQuery("SELECT available, reserved FROM payments WHERE user_id = '0'")) {
                    assertTrue(rows.next());
                    assertEquals(new java.math.BigDecimal("74.63"), rows.getBigDecimal(1));
                assertEquals(new java.math.BigDecimal("25.37"), rows.getBigDecimal(2));
                }
            }
            context.getBean(PaymentRepository.class).complete("0", new java.math.BigDecimal("10.00"));
            assertDecimalState(url, "74.63", "15.37");
        }
    }

    private org.springframework.context.annotation.AnnotationConfigApplicationContext context(String url) {
        var context = new org.springframework.context.annotation.AnnotationConfigApplicationContext();
        context.getEnvironment().getPropertySources().addFirst(new org.springframework.core.env.MapPropertySource("test", java.util.Map.of("payment.store.url", url)));
        context.register(PaymentRepository.class);
        context.refresh();
        return context;
    }

    private void assertDecimalState(String url, String available, String reserved) throws Exception {
        try (var connection = DriverManager.getConnection(url, "sa", ""); var statement = connection.createStatement(); var rows = statement.executeQuery("SELECT available, reserved FROM payments WHERE user_id = '0'")) {
            assertTrue(rows.next());
            assertEquals(new java.math.BigDecimal(available), rows.getBigDecimal(1));
            assertEquals(new java.math.BigDecimal(reserved), rows.getBigDecimal(2));
        }
    }

    private void assertState(String url, int available, int reserved) throws Exception {
        try (var connection = DriverManager.getConnection(url, "sa", ""); var statement = connection.createStatement(); var rows = statement.executeQuery("SELECT available, reserved FROM payments WHERE user_id = '0'")) {
            assertTrue(rows.next());
            assertEquals(available, rows.getInt(1));
            assertEquals(reserved, rows.getInt(2));
        }
    }
}
