package io.github.ufukhalis.inventoryservice.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ufukhalis.inventoryservice.repository.InventoryRepository;
import io.github.ufukhalis.inventoryservice.model.OrderDTO;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;


@Service
public class InventoryService {
    private final KafkaTemplate<String, String> template;
    private final ObjectMapper objectMapper;
    private final InventoryRepository inventoryDB;

    public InventoryService(KafkaTemplate<String, String> template, ObjectMapper objectMapper, InventoryRepository inventoryDB) {
        this.template = template;
        this.objectMapper = objectMapper;
        this.inventoryDB = inventoryDB;
    }

    public void reserveInventory(OrderDTO order) {
        boolean accepted = inventoryDB.reserve(order.getProductId(), order.getProductCount());
        order.setOrderStatus(accepted ? "ACCEPT" : "REJECT");
        order.setSourceService("inventory-service");
        template.send("order-result-topic", order.getOrderId(), toJson(order));
    }

    public void confirmInventory(OrderDTO order) {
        if ("COMPLETED".equals(order.getOrderStatus())) {
            inventoryDB.complete(order.getProductId(), order.getProductCount());
        } else if ("ROLLBACK".equals(order.getOrderStatus())) {
            inventoryDB.rollback(order.getProductId(), order.getProductCount());
        } else {
            inventoryDB.requireProduct(order.getProductId());
        }
    }

    private String toJson(OrderDTO order) {
        try {
            return objectMapper.writeValueAsString(order);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Could not serialize order " + order.getOrderId(), e);
        }
    }
}
