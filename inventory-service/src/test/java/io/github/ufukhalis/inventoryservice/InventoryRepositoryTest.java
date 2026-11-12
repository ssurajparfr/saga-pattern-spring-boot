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

    @Test void concurrentInitializationAndFinalizations() throws Exception {
        String url = "jdbc:h2:file:" + directory.resolve("concurrent");
        // Create the table before racing the idempotent seed inserts.
        try (var connection = DriverManager.getConnection(url, "sa", ""); var statement = connection.createStatement()) {
            statement.execute("CREATE TABLE inventory (product_id VARCHAR PRIMARY KEY, available INT NOT NULL, reserved INT NOT NULL)");
        }
        try (var pool = Executors.newFixedThreadPool(2)) {
            var first = pool.submit(() -> new InventoryRepository(url));
            var second = pool.submit(() -> new InventoryRepository(url));
            first.get();
            second.get();
        }
        try (var connection = DriverManager.getConnection(url, "sa", ""); var statement = connection.createStatement(); var rows = statement.executeQuery("SELECT COUNT(*) FROM inventory")) {
            assertTrue(rows.next());
            assertEquals(10, rows.getInt(1));
        }
        var repository = new InventoryRepository(url);
        assertTrue(repository.reserve("0", 80));
        try (var pool = Executors.newFixedThreadPool(2)) {
            var first = pool.submit(() -> repository.complete("0", 20));
            var second = pool.submit(() -> repository.rollback("0", 20));
            first.get();
            second.get();
        }
        assertState(url, 40, 40);
    }

    @Test void contextRestartRetainsSeedsAndContinuesProcessing() throws Exception {
        String url = "jdbc:h2:file:" + directory.resolve("restart");
        try (var context = context(url)) {
            var repository = context.getBean(InventoryRepository.class);
            assertTrue(repository.reserve("0", 25));
        }
        try (var context = context(url)) {
            try (var connection = DriverManager.getConnection(url, "sa", ""); var statement = connection.createStatement()) {
                try (var count = statement.executeQuery("SELECT COUNT(*) FROM inventory")) {
                    assertTrue(count.next());
                    assertEquals(10, count.getInt(1));
                }
                try (var rows = statement.executeQuery("SELECT available, reserved FROM inventory WHERE product_id = '0'")) {
                    assertTrue(rows.next());
                    assertEquals(75, rows.getInt(1));
                assertEquals(25, rows.getInt(2));
                }
            }
            context.getBean(InventoryRepository.class).complete("0", 10);
            assertState(url, 75, 15);
        }
    }

    private org.springframework.context.annotation.AnnotationConfigApplicationContext context(String url) {
        var context = new org.springframework.context.annotation.AnnotationConfigApplicationContext();
        context.getEnvironment().getPropertySources().addFirst(new org.springframework.core.env.MapPropertySource("test", java.util.Map.of("inventory.store.url", url)));
        context.register(InventoryRepository.class);
        context.refresh();
        return context;
    }

    private void assertState(String url, int available, int reserved) throws Exception {
        try (var connection = DriverManager.getConnection(url, "sa", ""); var statement = connection.createStatement(); var rows = statement.executeQuery("SELECT available, reserved FROM inventory WHERE product_id = '0'")) {
            assertTrue(rows.next());
            assertEquals(available, rows.getInt(1));
            assertEquals(reserved, rows.getInt(2));
        }
    }
}
