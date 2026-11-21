package io.github.ufukhalis.orderservice.consumer;

import tools.jackson.databind.ObjectMapper;
import io.github.ufukhalis.orderservice.CorrelationId;
import tools.jackson.core.JsonParser;
import tools.jackson.core.JsonToken;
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
        if (orderRepository.recordResponse(order, this::toJson)) {
            orderService.requestDispatch();
        }
    }

    public synchronized Map<String, String> responsesFor(String orderId) {
        return orderRepository.responsesFor(orderId);
    }

    private OrderDTO fromJson(String message) {
        try (JsonParser parser = objectMapper.tokenStreamFactory().createParser(message)) {
            if (parser.nextToken() != JsonToken.START_OBJECT) return null;
            Set<String> fields = new HashSet<>();
            while (parser.nextToken() != JsonToken.END_OBJECT) {
                if (parser.currentToken() != JsonToken.PROPERTY_NAME) return null;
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
        } catch (RuntimeException e) {
            return null;
        }
    }

    private String toJson(OrderDTO order) {
        try {
            return objectMapper.writeValueAsString(order);
        } catch (tools.jackson.core.JacksonException e) {
            throw new IllegalStateException("Could not serialize order " + order.getOrderId(), e);
        }
    }
}
