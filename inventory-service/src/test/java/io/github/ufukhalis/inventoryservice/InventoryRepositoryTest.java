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

    @Test void reservationAndRejectionIntentsAreAtomic() throws Exception {
        String url = "jdbc:h2:file:" + directory.resolve("outbox");
        var repository = new InventoryRepository(url);
        assertThrows(IllegalStateException.class, () -> repository.reserveWithIntent("0", 10, "id", null, accepted -> "payload"));
        assertState(url, 100, 0);
        assertTrue(repository.reserveWithIntent("0", 10, "id", "results", accepted -> accepted ? "ACCEPT" : "REJECT"));
        assertFalse(repository.reserveWithIntent("0", 100, "id", "results", accepted -> accepted ? "ACCEPT" : "REJECT"));
        assertState(url, 90, 10);
        new InventoryRepository(url);
        try (var connection = DriverManager.getConnection(url, "sa", ""); var statement = connection.createStatement(); var rows = statement.executeQuery("SELECT correlation_id, message_key, destination, payload FROM outbox ORDER BY id")) {
            assertTrue(rows.next());
            assertEquals("id", rows.getString(1));
            assertEquals("id", rows.getString(2));
            assertEquals("results", rows.getString(3));
            assertEquals("ACCEPT", rows.getString(4));
            assertTrue(rows.next());
            assertEquals("REJECT", rows.getString(4));
            assertFalse(rows.next());
        }
    }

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
        var start = new java.util.concurrent.CountDownLatch(1);
        try (var pool = Executors.newFixedThreadPool(2)) {
            var first = pool.submit(() -> { start.await(); return new InventoryRepository(url); });
            var second = pool.submit(() -> { start.await(); return new InventoryRepository(url); });
            start.countDown();
            first.get();
            second.get();
        }
        try (var connection = DriverManager.getConnection(url, "sa", ""); var statement = connection.createStatement(); var rows = statement.executeQuery("SELECT COUNT(*) FROM inventory")) {
            assertTrue(rows.next());
            assertEquals(10, rows.getInt(1));
        }
        assertState(url, 100, 0);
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
