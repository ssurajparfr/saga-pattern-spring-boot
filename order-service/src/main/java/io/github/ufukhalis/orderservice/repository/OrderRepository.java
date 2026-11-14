package io.github.ufukhalis.orderservice.repository;

import io.github.ufukhalis.orderservice.model.OrderDTO;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Repository;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

@Repository
public class OrderRepository {
    private final String url;

    public OrderRepository(@Value("${order.store.url}") String url) {
        this.url = url;
        try (Connection connection = connect(); var statement = connection.createStatement()) {
            statement.execute("CREATE TABLE IF NOT EXISTS orders (order_id VARCHAR PRIMARY KEY, user_id VARCHAR, product_id VARCHAR, product_count INT NOT NULL, product_price DECIMAL(12,2), order_status VARCHAR, source_service VARCHAR)");
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot initialize order store", e);
        }
    }

    private Connection connect() throws SQLException {
        return DriverManager.getConnection(url, "sa", "");
    }

    public OrderDTO findById(String orderId) {
        try (Connection connection = connect(); var statement = connection.prepareStatement("SELECT * FROM orders WHERE order_id = ?")) {
            statement.setString(1, orderId);
            try (ResultSet rows = statement.executeQuery()) {
                return rows.next() ? read(rows) : null;
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot read order", e);
        }
    }

    public void create(OrderDTO order) {
        write(order, "INSERT INTO orders (order_id, user_id, product_id, product_count, product_price, order_status, source_service) VALUES (?, ?, ?, ?, ?, ?, ?)");
    }

    public void save(OrderDTO order) {
        write(order, "MERGE INTO orders (order_id, user_id, product_id, product_count, product_price, order_status, source_service) KEY(order_id) VALUES (?, ?, ?, ?, ?, ?, ?)");
    }

    private void write(OrderDTO order, String sql) {
        try (Connection connection = connect(); var statement = connection.prepareStatement(sql)) {
            statement.setString(1, order.getOrderId());
            statement.setString(2, order.getUserId());
            statement.setString(3, order.getProductId());
            statement.setInt(4, order.getProductCount());
            statement.setBigDecimal(5, order.getProductPrice());
            statement.setString(6, order.getOrderStatus());
            statement.setString(7, order.getSourceService());
            statement.executeUpdate();
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot save order", e);
        }
    }

    public List<OrderDTO> findAll() {
        try (Connection connection = connect(); var statement = connection.createStatement();
             ResultSet rows = statement.executeQuery("SELECT * FROM orders")) {
            List<OrderDTO> orders = new ArrayList<>();
            while (rows.next()) orders.add(read(rows));
            return orders;
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot list orders", e);
        }
    }

    private OrderDTO read(ResultSet row) throws SQLException {
        return new OrderDTO(row.getString("order_id"), row.getString("user_id"), row.getString("product_id"),
                row.getInt("product_count"), row.getBigDecimal("product_price"), row.getString("order_status"),
                row.getString("source_service"));
    }
}
