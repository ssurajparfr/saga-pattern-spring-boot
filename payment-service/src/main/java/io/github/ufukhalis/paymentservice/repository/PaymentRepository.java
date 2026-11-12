package io.github.ufukhalis.paymentservice.repository;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Repository;
import java.math.BigDecimal;
import java.sql.DriverManager;
import java.sql.SQLException;

@Repository
public class PaymentRepository {
    private final String url;

    public PaymentRepository(@Value("${payment.store.url}") String url) {
        this.url = url;
        try (var connection = DriverManager.getConnection(url, "sa", ""); var statement = connection.createStatement()) {
            statement.execute("CREATE TABLE IF NOT EXISTS payments (user_id VARCHAR PRIMARY KEY, name VARCHAR NOT NULL, available DECIMAL(30,2) NOT NULL, reserved DECIMAL(30,2) NOT NULL)");
            for (int i = 0; i < 10; i++) {
                try (var insert = connection.prepareStatement("INSERT INTO payments SELECT ?, ?, 100.00, 0.00 WHERE NOT EXISTS (SELECT 1 FROM payments WHERE user_id = ?)")) {
                    insert.setString(1, Integer.toString(i));
                    insert.setString(2, i + "-name");
                    insert.setString(3, Integer.toString(i));
                    try { insert.executeUpdate(); } catch (SQLException e) {
                        if (!"23505".equals(e.getSQLState())) throw e;
                    }
                }
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot initialize payment store", e);
        }
    }

    public boolean reserve(String id, BigDecimal amount) {
        return mutate(id, amount, "UPDATE payments SET available = available - ?, reserved = reserved + ? WHERE user_id = ? AND available >= ?", 2, true);
    }

    public void complete(String id, BigDecimal amount) {
        mutate(id, amount, "UPDATE payments SET reserved = reserved - ? WHERE user_id = ?", 1, false);
    }

    public void rollback(String id, BigDecimal amount) {
        mutate(id, amount, "UPDATE payments SET available = available + ?, reserved = reserved - ? WHERE user_id = ? AND reserved <> 0", 2, false);
    }

    public void requireUser(String id) {
        try (var connection = DriverManager.getConnection(url, "sa", "");
             var query = connection.prepareStatement("SELECT user_id FROM payments WHERE user_id = ?")) {
            query.setString(1, id);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw new IllegalArgumentException("Unknown user " + id);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot read payment", e);
        }
    }

    private boolean mutate(String id, BigDecimal amount, String sql, int amounts, boolean reserve) {
        try (var connection = DriverManager.getConnection(url, "sa", "")) {
            connection.setAutoCommit(false);
            try (var lock = connection.prepareStatement("SELECT user_id FROM payments WHERE user_id = ? FOR UPDATE")) {
                lock.setString(1, id);
                try (var rows = lock.executeQuery()) {
                    if (!rows.next()) throw new IllegalArgumentException("Unknown user " + id);
                }
                try (var update = connection.prepareStatement(sql)) {
                    int index = 1;
                    for (int i = 0; i < amounts; i++) update.setBigDecimal(index++, amount);
                    update.setString(index++, id);
                    if (reserve) update.setBigDecimal(index, amount);
                    boolean changed = update.executeUpdate() != 0;
                    connection.commit();
                    return changed;
                }
            } catch (Exception e) {
                connection.rollback();
                throw e;
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot mutate payment", e);
        }
    }
}
