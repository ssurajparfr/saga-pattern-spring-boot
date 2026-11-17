package io.github.ufukhalis.paymentservice.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ufukhalis.paymentservice.model.OrderDTO;
import io.github.ufukhalis.paymentservice.repository.PaymentRepository;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

@Service
public class PaymentService {
    private final OutboxDispatcher dispatcher;
    private final java.util.concurrent.atomic.AtomicBoolean dispatching = new java.util.concurrent.atomic.AtomicBoolean();
    private final ObjectMapper objectMapper;
    private final PaymentRepository payments;

    public PaymentService(KafkaTemplate<String, String> template, ObjectMapper objectMapper, PaymentRepository payments) {
        this.dispatcher = new OutboxDispatcher(payments, template);
        this.objectMapper = objectMapper;
        this.payments = payments;
    }

    public void reservePayment(OrderDTO order) {
        payments.reserveWithIntent(order.getUserId(), order.getProductPrice(), order.getOrderId(),
                "order-result-topic", accepted -> {
                    order.setOrderStatus(accepted ? "ACCEPT" : "REJECT");
                    order.setSourceService("payment-service");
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
