package io.github.ufukhalis.orderservice.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ufukhalis.orderservice.CorrelationId;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import io.github.ufukhalis.orderservice.model.OrderDTO;
import io.github.ufukhalis.orderservice.model.PriceRules;
import io.github.ufukhalis.orderservice.repository.OrderRepository;
import io.github.ufukhalis.orderservice.service.OrderService;
import org.springframework.beans.factory.annotation.Autowired;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

@Component
public class KafkaConsumer {
    private static final Logger logger = LoggerFactory.getLogger(KafkaConsumer.class);
    private final OrderService orderService;
    private final OrderRepository orderRepository;
    private final ObjectMapper objectMapper;
    private final DeadLetterHandler deadLetters;
    private final Map<String, Map<String, String>> responses = new HashMap<>();
    private static final Set<String> PARTICIPANTS = Set.of("inventory-service", "payment-service");
    private static final Set<String> FIELDS = Set.of("orderId", "userId", "productId", "productCount", "productPrice", "orderStatus", "sourceService");

    public KafkaConsumer(KafkaTemplate<String, String> template, OrderRepository orderRepository,
                         ObjectMapper objectMapper) {
        this(template, orderRepository, objectMapper, new OrderService(orderRepository, template, objectMapper), new DeadLetterHandler(template, objectMapper));
    }

    @Autowired
    public KafkaConsumer(KafkaTemplate<String, String> template, OrderRepository orderRepository,
                         ObjectMapper objectMapper, OrderService orderService, DeadLetterHandler deadLetters) {
        this.orderService = orderService;
        this.orderRepository = orderRepository;
        this.objectMapper = objectMapper;
        this.deadLetters = deadLetters;
    }

    @KafkaListener(id = "payment", topics = "order-result-topic", groupId = "order-service")
    public synchronized void onOrderResultEventReceived(String message) {
        String correlation = deadLetters.correlation(message);
        OrderDTO order = fromJson(message);
        if (order == null) {
            logger.warn("Invalid result correlation={} outcome=dead-letter", correlation);
            deadLetters.publish(correlation, "invalid");
            return;
        }
        for (int attempt = 1; attempt <= 3; attempt++) {
            try {
                process(fromJson(message));
                logger.info("Processed correlation={} attempt={} outcome=success", correlation, attempt);
                return;
            } catch (RuntimeException e) {
                logger.warn("Processing failed correlation={} attempt={}", correlation, attempt);
            }
        }
        logger.warn("Processing exhausted correlation={} attempts=3 outcome=dead-letter", correlation);
        deadLetters.publish(correlation, "processing-exhausted");
    }

    private void process(OrderDTO order) {
        String status = order.getOrderStatus();
        String source = order.getSourceService();
        if (!("ACCEPT".equals(status) || "REJECT".equals(status))
                || source == null || !PARTICIPANTS.contains(source) || order.getOrderId() == null) {
            return;
        }
        OrderDTO current = orderRepository.findById(order.getOrderId());
        if (current == null || !("NEW".equals(current.getOrderStatus())
                || "WAITING".equals(current.getOrderStatus()))) {
            return;
        }
        Map<String, String> recorded = responses.getOrDefault(order.getOrderId(), Map.of());
        if (recorded.containsKey(source)) {
            return;
        }
        if ("REJECT".equals(status)) {
            order.setOrderStatus("ROLLBACK");
            String result = toJson(order);
            order.setOrderStatus("CANCELLED");
            orderRepository.saveWithIntent(order, "order-topic", result);
            responses.computeIfAbsent(order.getOrderId(), key -> new HashMap<>()).put(source, status);
            orderService.requestDispatch();
        } else if (recorded.size() + 1 == PARTICIPANTS.size()) {
            order.setOrderStatus("COMPLETED");
            orderRepository.saveWithIntent(order, "order-topic", toJson(order));
            responses.computeIfAbsent(order.getOrderId(), key -> new HashMap<>()).put(source, status);
            orderService.requestDispatch();
        } else {
            order.setOrderStatus("WAITING");
            orderRepository.save(order);
            responses.computeIfAbsent(order.getOrderId(), key -> new HashMap<>()).put(source, status);
        }
    }

    public synchronized Map<String, String> responsesFor(String orderId) {
        return Map.copyOf(responses.getOrDefault(orderId, Map.of()));
    }

    private OrderDTO fromJson(String message) {
        try (JsonParser parser = objectMapper.getFactory().createParser(message)) {
            if (parser.nextToken() != JsonToken.START_OBJECT) return null;
            Set<String> fields = new HashSet<>();
            while (parser.nextToken() != JsonToken.END_OBJECT) {
                if (parser.currentToken() != JsonToken.FIELD_NAME) return null;
                String name = parser.currentName();
                JsonToken token = parser.nextToken();
                if (token == null) return null;
                if (FIELDS.contains(name)) {
                    if (!fields.add(name)) return null;
                    if ("productPrice".equals(name)) {
                        if (!(token == JsonToken.VALUE_NUMBER_INT || token == JsonToken.VALUE_NUMBER_FLOAT)
                                || !PriceRules.valid(parser.getDecimalValue())) return null;
                    } else if ("productCount".equals(name)) {
                        if (token != JsonToken.VALUE_NUMBER_INT) return null;
                        if (parser.getIntValue() <= 0) return null;
                    } else if (token != JsonToken.VALUE_STRING) return null;
                }
                parser.skipChildren();
            }
            if (parser.nextToken() != null || fields.size() != FIELDS.size()) return null;
            OrderDTO order = objectMapper.readValue(message, OrderDTO.class);
            if (!CorrelationId.isSafe(order.getOrderId()) || order.getUserId().isBlank()
                    || order.getProductId().isBlank() || order.getOrderStatus().isBlank()
                    || order.getSourceService().isBlank()) return null;
            return order;
        } catch (IOException | RuntimeException e) {
            return null;
        }
    }

    private String toJson(OrderDTO order) {
        try {
            return objectMapper.writeValueAsString(order);
        } catch (IOException e) {
            throw new IllegalStateException("Could not serialize order " + order.getOrderId(), e);
        }
    }
}
