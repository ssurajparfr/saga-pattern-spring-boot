package io.github.ufukhalis.inventoryservice.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ufukhalis.inventoryservice.CorrelationId;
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
    private final DeadLetterHandler deadLetters;

    public KafkaConsumer(InventoryService inventoryService, ObjectMapper objectMapper, DeadLetterHandler deadLetters) {
        this.inventoryService = inventoryService;
        this.objectMapper = objectMapper;
        this.deadLetters = deadLetters;
    }

    @KafkaListener(id = "order-topic", topics = "order-topic", groupId = "inventory-service")
    public void onOrderEventReceived(String message) {
        String correlation = deadLetters.correlation(message);
        OrderDTO order = parse(message);
        if (order == null) {
            logger.warn("Invalid event correlation={} outcome=dead-letter", correlation);
            deadLetters.publish(correlation, "invalid");
            return;
        }
        for (int attempt = 1; attempt <= 3; attempt++) {
            try {
                process(parse(message));
                logger.info("Processed correlation={} attempt={} outcome=success", correlation, attempt);
                return;
            } catch (RuntimeException e) {
                logger.warn("Processing failed correlation={} attempt={}", correlation, attempt);
            }
        }
        logger.warn("Processing exhausted correlation={} attempts=3 outcome=dead-letter", correlation);
        deadLetters.publish(correlation, "processing-exhausted");
    }

    private OrderDTO parse(String message) {
        OrderDTO order;
        try (JsonParser parser = objectMapper.getFactory().createParser(message)) {
            if (parser.nextToken() != JsonToken.START_OBJECT) throw new IOException("Expected object");
            Set<String> fields = new HashSet<>();
            boolean invalid = false;
            while (parser.nextToken() != JsonToken.END_OBJECT) {
                if (parser.currentToken() != JsonToken.FIELD_NAME) throw new IOException("Expected field");
                String name = parser.currentName();
                JsonToken token = parser.nextToken();
                if (token == null) throw new IOException("Incomplete JSON");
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
            if (!CorrelationId.isSafe(order.getOrderId()) || order.getUserId().isBlank()
                    || order.getProductId().isBlank() || order.getOrderStatus().isBlank()
                    || order.getSourceService().isBlank()) return null;
            return order;
        } catch (IOException | RuntimeException e) {
            return null;
        }
    }

    private void process(OrderDTO order) {
        if ("NEW".equals(order.getOrderStatus())) {
            inventoryService.reserveInventory(order);
        } else {
            inventoryService.confirmInventory(order);
        }
    }
}
