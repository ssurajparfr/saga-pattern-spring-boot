package io.github.ufukhalis.inventoryservice;

import io.github.ufukhalis.inventoryservice.repository.InventoryRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.sql.DriverManager;
import java.util.concurrent.Executors;

import static org.junit.jupiter.api.Assertions.*;

class InventoryRepositoryTest {
    @TempDir Path directory;

    @Test void competingReservationsAndFailedWrites() throws Exception {
        String url = "jdbc:h2:file:" + directory.resolve("inventory");
        var repository = new InventoryRepository(url);
        try (var pool = Executors.newFixedThreadPool(2)) {
            var first = pool.submit(() -> repository.reserve("0", 80));
            var second = pool.submit(() -> repository.reserve("0", 80));
            assertNotEquals(first.get(), second.get());
        }
        assertState(url, 20, 80);
        try (var connection = DriverManager.getConnection(url, "sa", ""); var statement = connection.createStatement()) {
            statement.execute("ALTER TABLE inventory ADD CONSTRAINT no_change CHECK (product_id <> '0' OR (available = 20 AND reserved = 80))");
        }
        assertThrows(IllegalStateException.class, () -> repository.reserve("0", 1));
        assertThrows(IllegalStateException.class, () -> repository.complete("0", 1));
        assertThrows(IllegalStateException.class, () -> repository.rollback("0", 1));
        assertState(url, 20, 80);
        new InventoryRepository(url);
        assertState(url, 20, 80);
    }

    private void assertState(String url, int available, int reserved) throws Exception {
        try (var connection = DriverManager.getConnection(url, "sa", ""); var statement = connection.createStatement(); var rows = statement.executeQuery("SELECT available, reserved FROM inventory WHERE product_id = '0'")) {
            assertTrue(rows.next());
            assertEquals(available, rows.getInt(1));
            assertEquals(reserved, rows.getInt(2));
        }
    }
}
