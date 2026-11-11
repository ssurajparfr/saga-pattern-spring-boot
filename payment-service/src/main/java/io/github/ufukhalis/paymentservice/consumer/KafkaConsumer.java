package io.github.ufukhalis.paymentservice.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ufukhalis.paymentservice.model.OrderDTO;
import io.github.ufukhalis.paymentservice.service.PaymentService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.io.IOException;

@Component
public class KafkaConsumer {
    private static final Logger logger = LoggerFactory.getLogger(KafkaConsumer.class);
    private final PaymentService paymentService;
    private final ObjectMapper objectMapper;

    public KafkaConsumer(PaymentService paymentService, ObjectMapper objectMapper) {
        this.paymentService = paymentService;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(id = "order-topic", topics = "order-topic", groupId = "payment-service")
    public void onOrderEventReceived(String message) {
        OrderDTO order;
        try {
            order = objectMapper.readValue(message, OrderDTO.class);
        } catch (IOException e) {
            throw new IllegalArgumentException("Could not deserialize order event", e);
        }
        logger.info("Order received {}", order);

        if ("NEW".equals(order.getOrderStatus())) {
            paymentService.reservePayment(order);
        } else {
            paymentService.completePayment(order);
        }
    }
}
