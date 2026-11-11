package io.github.ufukhalis.orderservice.repository;

import io.github.ufukhalis.orderservice.model.OrderDTO;
import org.springframework.stereotype.Repository;

import java.util.ArrayList;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Repository
public class OrderRepository {
    private final Map<String, OrderDTO> orderDB = new ConcurrentHashMap<>();

    public OrderDTO findById(String orderId) {
        return orderDB.get(orderId);
    }

    public void save(OrderDTO order) {
        orderDB.put(order.getOrderId(), order);
    }

    public java.util.List<OrderDTO> findAll() {
        return new ArrayList<>(orderDB.values());
    }
}
