package io.github.ufukhalis.paymentservice.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ufukhalis.paymentservice.model.OrderDTO;
import io.github.ufukhalis.paymentservice.model.User;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.IntStream;

@Service
public class PaymentService {
    private static final Logger logger = LoggerFactory.getLogger(PaymentService.class);
    private final KafkaTemplate<String, String> template;
    private final ObjectMapper objectMapper;
    private final Map<String, User> userDB = new ConcurrentHashMap<>();

    public PaymentService(KafkaTemplate<String, String> template, ObjectMapper objectMapper) {
        this.template = template;
        this.objectMapper = objectMapper;
    }

    @PostConstruct
    public void initUsers() {
        IntStream.range(0, 10).forEach(i -> {
            User user = new User(Integer.toString(i), i + "-name", new BigDecimal("100.00"), BigDecimal.ZERO);
            logger.info("User created {}", user);
            userDB.put(user.getId(), user);
        });
    }

    public void reservePayment(OrderDTO order) {
        User user = userDB.get(order.getUserId());
        if (user == null) {
            throw new IllegalArgumentException("Unknown user " + order.getUserId());
        }

        if (order.getProductPrice().compareTo(user.getAvailableAmount()) <= 0) {
            order.setOrderStatus("ACCEPT");
            user.setReservedAmount(user.getReservedAmount().add(order.getProductPrice()));
            user.setAvailableAmount(user.getAvailableAmount().subtract(order.getProductPrice()));
            logger.info("Payment accepted {}", user);
        } else {
            order.setOrderStatus("REJECT");
            logger.info("Payment rejected {}", user);
        }

        order.setSourceService("payment-service");
        template.send("order-result-topic", order.getOrderId(), toJson(order));
        logger.info("Payment reserve operation completed {}", user);
    }

    public void completePayment(OrderDTO order) {
        User user = userDB.get(order.getUserId());
        if (user == null) {
            throw new IllegalArgumentException("Unknown user " + order.getUserId());
        }

        if ("COMPLETED".equals(order.getOrderStatus())) {
            user.setReservedAmount(user.getReservedAmount().subtract(order.getProductPrice()));
            logger.info("Order completed for payment {}", user);
        } else if ("ROLLBACK".equals(order.getOrderStatus())) {
            if (user.getReservedAmount().signum() != 0) {
                user.setReservedAmount(user.getReservedAmount().subtract(order.getProductPrice()));
                user.setAvailableAmount(user.getAvailableAmount().add(order.getProductPrice()));
            } else {
                logger.info("No need to roll back reserved amount {}", user);
            }
            logger.info("Order rolled back for payment {}", user);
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
