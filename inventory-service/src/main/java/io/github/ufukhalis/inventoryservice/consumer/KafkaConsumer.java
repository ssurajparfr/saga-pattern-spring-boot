package io.github.ufukhalis.inventoryservice.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import io.github.ufukhalis.inventoryservice.model.PriceRules;
import java.util.HashSet;
import java.util.Set;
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
        String orderId = null;
        try (JsonParser parser = objectMapper.getFactory().createParser(message)) {
            if (parser.nextToken() != JsonToken.START_OBJECT) throw new IOException("Expected object");
            Set<String> fields = new HashSet<>();
            boolean invalid = false;
            while (parser.nextToken() != JsonToken.END_OBJECT) {
                if (parser.currentToken() != JsonToken.FIELD_NAME) throw new IOException("Expected field");
                String name = parser.currentName();
                JsonToken token = parser.nextToken();
                if (token == null) throw new IOException("Incomplete JSON");
                if ("orderId".equals(name) && token == JsonToken.VALUE_STRING) {
                    String candidate = parser.getText();
                    if (candidate.matches("[A-Za-z0-9_-]{1,100}")) orderId = candidate;
                }
                if (Set.of("orderId", "userId", "productId", "productCount", "productPrice", "orderStatus", "sourceService").contains(name)) {
                    if (!fields.add(name) || token == JsonToken.VALUE_NULL) invalid = true;
                    if ("productPrice".equals(name)) {
                        if (!(token == JsonToken.VALUE_NUMBER_INT || token == JsonToken.VALUE_NUMBER_FLOAT) || !PriceRules.valid(parser.getDecimalValue())) invalid = true;
                    } else if ("productCount".equals(name)) {
                        if (token != JsonToken.VALUE_NUMBER_INT) invalid = true;
                        else parser.getIntValue();
                    } else if (token != JsonToken.VALUE_STRING) {
                        invalid = true;
                    }
                }
                parser.skipChildren();
            }
            if (parser.nextToken() != null || fields.size() != 7 || invalid) throw new IOException("Incomplete event");
            order = objectMapper.readValue(message, OrderDTO.class);
        } catch (IOException | RuntimeException e) {
            if (orderId == null) logger.warn("Rejected invalid order event");
            else logger.warn("Rejected invalid order event for order {}", orderId);
            return;
        }
        logger.info("Order received {}", order);

        if ("NEW".equals(order.getOrderStatus())) {
            inventoryService.reserveInventory(order);
        } else {
            inventoryService.confirmInventory(order);
        }
    }
}
