package io.github.ufukhalis.inventoryservice.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ufukhalis.inventoryservice.model.Inventory;
import io.github.ufukhalis.inventoryservice.model.OrderDTO;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import jakarta.annotation.PostConstruct;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.IntStream;

@Service
public class InventoryService {
    private static final Logger logger = LoggerFactory.getLogger(InventoryService.class);
    private final KafkaTemplate<String, String> template;
    private final ObjectMapper objectMapper;
    private final Map<String, Inventory> inventoryDB = new ConcurrentHashMap<>();

    public InventoryService(KafkaTemplate<String, String> template, ObjectMapper objectMapper) {
        this.template = template;
        this.objectMapper = objectMapper;
    }

    @PostConstruct
    public void initInventories() {
        IntStream.range(0, 10).forEach(i -> {
            Inventory inventory = new Inventory(Integer.toString(i), 100, 0);
            logger.info("Inventory created {}", inventory);
            inventoryDB.put(inventory.getProductId(), inventory);
        });
    }

    public void reserveInventory(OrderDTO order) {
        Inventory inventory = inventoryDB.get(order.getProductId());
        if (inventory == null) {
            throw new IllegalArgumentException("Unknown product " + order.getProductId());
        }

        if (order.getProductCount() <= inventory.getAvailableItems()) {
            inventory.setReservedItems(inventory.getReservedItems() + order.getProductCount());
            inventory.setAvailableItems(inventory.getAvailableItems() - order.getProductCount());
            order.setOrderStatus("ACCEPT");
            logger.info("Inventory accepted {}", inventory);
        } else {
            order.setOrderStatus("REJECT");
            logger.info("Inventory rejected {}", inventory);
        }

        order.setSourceService("inventory-service");
        template.send("order-result-topic", order.getOrderId(), toJson(order));
        logger.info("Inventory reserve operation completed {}", inventory);
    }

    public void confirmInventory(OrderDTO order) {
        Inventory inventory = inventoryDB.get(order.getProductId());
        if (inventory == null) {
            throw new IllegalArgumentException("Unknown product " + order.getProductId());
        }

        if ("COMPLETED".equals(order.getOrderStatus())) {
            inventory.setReservedItems(inventory.getReservedItems() - order.getProductCount());
            logger.info("Order completed for inventory {}", inventory);
        } else if ("ROLLBACK".equals(order.getOrderStatus())) {
            if (inventory.getReservedItems() != 0) {
                inventory.setReservedItems(inventory.getReservedItems() - order.getProductCount());
                inventory.setAvailableItems(inventory.getAvailableItems() + order.getProductCount());
            } else {
                logger.info("No need to roll back reserved items {}", inventory);
            }
            logger.info("Order rolled back for inventory {}", inventory);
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
