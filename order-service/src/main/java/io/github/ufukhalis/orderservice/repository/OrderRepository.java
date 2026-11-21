package io.github.ufukhalis.orderservice.repository;

import io.github.ufukhalis.orderservice.model.OrderDTO;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;

@Repository
public class OrderRepository {
    private final JdbcTemplate jdbc;
    private final TransactionTemplate transactions;
    private static final String INSERT = "INSERT INTO orders (order_id, user_id, product_id, product_count, product_price, order_status, source_service) VALUES (?, ?, ?, ?, ?, ?, ?)";
    private static final String UPSERT = INSERT + " ON CONFLICT (order_id) DO UPDATE SET user_id = EXCLUDED.user_id, product_id = EXCLUDED.product_id, product_count = EXCLUDED.product_count, product_price = EXCLUDED.product_price, order_status = EXCLUDED.order_status, source_service = EXCLUDED.source_service WHERE orders.order_status NOT IN ('COMPLETED', 'CANCELLED')";

    public OrderRepository(JdbcTemplate jdbc, TransactionTemplate transactions) {
        this.jdbc = jdbc;
        this.transactions = transactions;
    }

    public record Intent(long id, String correlationId, String destination, String key, String payload) { }

    private Intent intent(ResultSet rows, int row) throws SQLException {
        return new Intent(rows.getLong("id"), rows.getString("correlation_id"), rows.getString("destination"), rows.getString("message_key"), rows.getString("payload"));
    }

    public List<Intent> pendingIntents() {
        return jdbc.query("SELECT * FROM outbox ORDER BY id", this::intent);
    }

    public List<Intent> pendingBatch(long afterId, int limit) {
        return jdbc.query("SELECT o.* FROM outbox o WHERE o.id > ? AND NOT EXISTS "
                + "(SELECT 1 FROM outbox earlier WHERE earlier.correlation_id = o.correlation_id AND earlier.id < o.id) "
                + "ORDER BY o.id LIMIT ?", this::intent, afterId, limit);
    }

    public void removeIntent(long id) {
        jdbc.update("DELETE FROM outbox WHERE id = ?", id);
    }

    public void dispatchIntent(long id, Predicate<Intent> send) {
        transactions.executeWithoutResult(status -> {
            var rows = jdbc.query("SELECT o.* FROM outbox o WHERE o.id = ? AND NOT EXISTS "
                    + "(SELECT 1 FROM outbox earlier WHERE earlier.correlation_id = o.correlation_id AND earlier.id < o.id) "
                    + "FOR UPDATE OF o SKIP LOCKED", this::intent, id);
            if (!rows.isEmpty() && send.test(rows.get(0))) removeIntent(id);
        });
    }

    public OrderDTO findById(String orderId) {
        var rows = jdbc.query("SELECT * FROM orders WHERE order_id = ?", this::read, orderId);
        return rows.isEmpty() ? null : rows.get(0);
    }

    public Map<String, String> responsesFor(String orderId) {
        return jdbc.query("SELECT participant, response FROM participant_responses WHERE order_id = ?",
                (rows, row) -> Map.entry(rows.getString(1), rows.getString(2)), orderId).stream()
                .collect(Collectors.toUnmodifiableMap(Map.Entry::getKey, Map.Entry::getValue));
    }

    public boolean recordResponse(OrderDTO order, Function<OrderDTO, String> serialize) {
        return Boolean.TRUE.equals(transactions.execute(status -> {
            var current = jdbc.query("SELECT * FROM orders WHERE order_id = ? FOR UPDATE", this::read, order.getOrderId());
            if (current.isEmpty() || !("NEW".equals(current.get(0).getOrderStatus())
                    || "WAITING".equals(current.get(0).getOrderStatus()))) return false;
            String source = order.getSourceService();
            String response = order.getOrderStatus();
            if (jdbc.update("INSERT INTO participant_responses (order_id, participant, response) VALUES (?, ?, ?) ON CONFLICT DO NOTHING",
                    order.getOrderId(), source, response) == 0) return false;
            if ("REJECT".equals(response)) {
                order.setOrderStatus("ROLLBACK");
                String payload = serialize.apply(order);
                order.setOrderStatus("CANCELLED");
                finalizeResponse(order, "order-topic", payload);
                return true;
            }
            if (responsesFor(order.getOrderId()).size() == 2) {
                order.setOrderStatus("COMPLETED");
                finalizeResponse(order, "order-topic", serialize.apply(order));
                return true;
            }
            order.setOrderStatus("WAITING");
            save(order);
            return false;
        }));
    }

    public void create(OrderDTO order) { rejectFinalWithoutIntent(order); write(order, INSERT); }
    public void save(OrderDTO order) { rejectFinalWithoutIntent(order); write(order, UPSERT); }
    public void createWithIntent(OrderDTO order, String destination, String payload) { rejectFinalWithoutIntent(order); writeWithIntent(order, destination, payload, INSERT); }
    public void saveWithIntent(OrderDTO order, String destination, String payload) {
        throw new IllegalStateException("Finalization requires a newly recorded participant response");
    }

    private void finalizeResponse(OrderDTO order, String destination, String payload) {
        var current = jdbc.query("SELECT * FROM orders WHERE order_id = ? FOR UPDATE", this::read, order.getOrderId());
        if (current.isEmpty() || !("NEW".equals(current.get(0).getOrderStatus())
                || "WAITING".equals(current.get(0).getOrderStatus()))) {
            throw new IllegalStateException("Cannot finalize an unknown or final order");
        }
        var responses = responsesFor(order.getOrderId());
        boolean backed = "COMPLETED".equals(order.getOrderStatus())
                ? "ACCEPT".equals(responses.get("inventory-service")) && "ACCEPT".equals(responses.get("payment-service"))
                : "CANCELLED".equals(order.getOrderStatus()) && responses.containsValue("REJECT");
        if (!backed) throw new IllegalStateException("Final decision is not backed by participant responses");
        writeWithIntent(order, destination, payload, UPSERT);
    }

    private void writeWithIntent(OrderDTO order, String destination, String payload, String sql) {
        try {
            transactions.executeWithoutResult(status -> {
                if (isFinal(order) && jdbc.queryForObject("SELECT count(*) FROM orders WHERE order_id = ?", Integer.class, order.getOrderId()) == 0) {
                    throw new IllegalStateException("Cannot finalize an unknown order");
                }
                write(order, sql);
                jdbc.update("INSERT INTO outbox (correlation_id, destination, message_key, payload) VALUES (?, ?, ?, ?)",
                        order.getOrderId(), destination, order.getOrderId(), payload);
            });
        } catch (DataAccessException e) {
            throw new IllegalStateException("Cannot save order and publication intent", e);
        }
    }

    private void write(OrderDTO order, String sql) {
        try {
            int changed = jdbc.update(sql, order.getOrderId(), order.getUserId(), order.getProductId(), order.getProductCount(),
                    order.getProductPrice(), order.getOrderStatus(), order.getSourceService());
            if (changed == 0) throw new IllegalStateException("Order is already finalized");
        } catch (DataAccessException e) {
            throw new IllegalStateException("Cannot save order", e);
        }
    }

    private boolean isFinal(OrderDTO order) {
        return "COMPLETED".equals(order.getOrderStatus()) || "CANCELLED".equals(order.getOrderStatus());
    }

    private void rejectFinalWithoutIntent(OrderDTO order) {
        if (!"NEW".equals(order.getOrderStatus()) && !"WAITING".equals(order.getOrderStatus())) {
            throw new IllegalStateException("Only non-final order states can be saved without an intent");
        }
    }

    public List<OrderDTO> findAll() { return jdbc.query("SELECT * FROM orders", this::read); }

    private OrderDTO read(ResultSet row, int index) throws SQLException {
        return new OrderDTO(row.getString("order_id"), row.getString("user_id"), row.getString("product_id"),
                row.getInt("product_count"), row.getBigDecimal("product_price"), row.getString("order_status"),
                row.getString("source_service"));
    }
}
