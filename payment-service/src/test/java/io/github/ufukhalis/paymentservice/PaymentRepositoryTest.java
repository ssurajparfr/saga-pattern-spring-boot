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

    private void assertState(String url, int available, int reserved) throws Exception {
        try (var connection = DriverManager.getConnection(url, "sa", ""); var statement = connection.createStatement(); var rows = statement.executeQuery("SELECT available, reserved FROM payments WHERE user_id = '0'")) {
            assertTrue(rows.next());
            assertEquals(available, rows.getInt(1));
            assertEquals(reserved, rows.getInt(2));
        }
    }
}
