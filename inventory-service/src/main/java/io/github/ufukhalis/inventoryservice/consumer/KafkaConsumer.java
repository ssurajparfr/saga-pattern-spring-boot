package io.github.ufukhalis.inventoryservice.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ufukhalis.inventoryservice.model.OrderDTO;
import io.github.ufukhalis.inventoryservice.service.InventoryService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.io.IOException;

@Component
public class KafkaConsumer {
    private static final Logger logger = LoggerFactory.getLogger(KafkaConsumer.class);
    private final InventoryService inventoryService;
    private final ObjectMapper objectMapper;

    public KafkaConsumer(InventoryService inventoryService, ObjectMapper objectMapper) {
        this.inventoryService = inventoryService;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(id = "order-topic", topics = "order-topic", groupId = "inventory-service")
    public void onOrderEventReceived(String message) {
        OrderDTO order;
        try {
            order = objectMapper.readValue(message, OrderDTO.class);
        } catch (IOException e) {
            throw new IllegalArgumentException("Could not deserialize order event", e);
        }
        logger.info("Order received {}", order);

        if ("NEW".equals(order.getOrderStatus())) {
            inventoryService.reserveInventory(order);
        } else {
            inventoryService.confirmInventory(order);
        }
    }
}
