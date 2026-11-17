package io.github.ufukhalis.inventoryservice.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ufukhalis.inventoryservice.repository.InventoryRepository;
import io.github.ufukhalis.inventoryservice.model.OrderDTO;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;


@Service
public class InventoryService {
    private final OutboxDispatcher dispatcher;
    private final java.util.concurrent.atomic.AtomicBoolean dispatching = new java.util.concurrent.atomic.AtomicBoolean();
    private final ObjectMapper objectMapper;
    private final InventoryRepository inventoryDB;

    public InventoryService(KafkaTemplate<String, String> template, ObjectMapper objectMapper, InventoryRepository inventoryDB) {
        this.dispatcher = new OutboxDispatcher(inventoryDB, template);
        this.objectMapper = objectMapper;
        this.inventoryDB = inventoryDB;
    }

    public void reserveInventory(OrderDTO order) {
        inventoryDB.reserveWithIntent(order.getProductId(), order.getProductCount(), order.getOrderId(),
                "order-result-topic", accepted -> {
                    order.setOrderStatus(accepted ? "ACCEPT" : "REJECT");
                    order.setSourceService("inventory-service");
                    return toJson(order);
                });
        requestDispatch();
    }

    private void requestDispatch() {
        if (dispatching.compareAndSet(false, true)) {
            Thread.ofVirtual().start(() -> {
                try {
                    dispatcher.dispatch();
                } finally {
                    dispatching.set(false);
                }
            });
        }
    }

    @Scheduled(initialDelay = 1000, fixedDelay = 30000)
    public void recoverPending() {
        dispatcher.dispatch();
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
