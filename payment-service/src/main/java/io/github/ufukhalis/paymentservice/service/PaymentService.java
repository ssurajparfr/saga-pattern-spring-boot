package io.github.ufukhalis.paymentservice.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ufukhalis.paymentservice.model.OrderDTO;
import io.github.ufukhalis.paymentservice.repository.PaymentRepository;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class PaymentService {
    private final KafkaTemplate<String, String> template;
    private final ObjectMapper objectMapper;
    private final PaymentRepository payments;

    public PaymentService(KafkaTemplate<String, String> template, ObjectMapper objectMapper, PaymentRepository payments) {
        this.template = template;
        this.objectMapper = objectMapper;
        this.payments = payments;
    }

    public void reservePayment(OrderDTO order) {
        boolean accepted = payments.reserve(order.getUserId(), order.getProductPrice());
        order.setOrderStatus(accepted ? "ACCEPT" : "REJECT");
        order.setSourceService("payment-service");
        template.send("order-result-topic", order.getOrderId(), toJson(order));
    }

    public void completePayment(OrderDTO order) {
        if ("COMPLETED".equals(order.getOrderStatus())) {
            payments.complete(order.getUserId(), order.getProductPrice());
        } else if ("ROLLBACK".equals(order.getOrderStatus())) {
            payments.rollback(order.getUserId(), order.getProductPrice());
        } else {
            payments.requireUser(order.getUserId());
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
