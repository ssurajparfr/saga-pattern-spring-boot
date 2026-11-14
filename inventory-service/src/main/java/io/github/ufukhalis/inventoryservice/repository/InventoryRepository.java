package io.github.ufukhalis.inventoryservice.repository;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Repository;

import java.sql.DriverManager;
import java.sql.SQLException;

@Repository
public class InventoryRepository {
    private final String url;

    public InventoryRepository(@Value("${inventory.store.url}") String url) {
        this.url = url;
        try (var connection = DriverManager.getConnection(url, "sa", ""); var statement = connection.createStatement()) {
            statement.execute("CREATE TABLE IF NOT EXISTS inventory (product_id VARCHAR PRIMARY KEY, available INT NOT NULL, reserved INT NOT NULL)");
            for (int i = 0; i < 10; i++) {
                try (var insert = connection.prepareStatement("INSERT INTO inventory SELECT ?, 100, 0 WHERE NOT EXISTS (SELECT 1 FROM inventory WHERE product_id = ?)") ) {
                    insert.setString(1, Integer.toString(i));
                    insert.setString(2, Integer.toString(i));
                    try { insert.executeUpdate(); } catch (SQLException e) {
                        if (!"23505".equals(e.getSQLState())) throw e;
                    }
                }
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot initialize inventory store", e);
        }
    }

    public boolean reserve(String id, int count) {
        return mutate(id, count, "UPDATE inventory SET available = available - ?, reserved = reserved + ? WHERE product_id = ? AND available >= ?", true);
    }

    public void complete(String id, int count) {
        mutate(id, count, "UPDATE inventory SET reserved = reserved - ? WHERE product_id = ?", false);
    }

    public void rollback(String id, int count) {
        mutate(id, count, "UPDATE inventory SET available = available + ?, reserved = reserved - ? WHERE product_id = ? AND reserved <> 0", false);
    }

    public void requireProduct(String id) {
        try (var connection = DriverManager.getConnection(url, "sa", "");
             var query = connection.prepareStatement("SELECT product_id FROM inventory WHERE product_id = ?")) {
            query.setString(1, id);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw new IllegalArgumentException("Unknown product " + id);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot read inventory", e);
        }
    }

    private boolean mutate(String id, int count, String sql, boolean reserve) {
        try (var connection = DriverManager.getConnection(url, "sa", "")) {
            connection.setAutoCommit(false);
            try (var lock = connection.prepareStatement("SELECT product_id FROM inventory WHERE product_id = ? FOR UPDATE")) {
                lock.setString(1, id);
                try (var rows = lock.executeQuery()) {
                    if (!rows.next()) throw new IllegalArgumentException("Unknown product " + id);
                }
                try (var update = connection.prepareStatement(sql)) {
                    update.setInt(1, count);
                    int index = 2;
                    if (!sql.contains("SET reserved = reserved - ? WHERE")) update.setInt(index++, count);
                    update.setString(index++, id);
                    if (reserve) update.setInt(index, count);
                    boolean changed = update.executeUpdate() != 0;
                    connection.commit();
                    return changed;
                }
            } catch (Exception e) {
                connection.rollback();
                throw e;
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot mutate inventory", e);
        }
    }
}
