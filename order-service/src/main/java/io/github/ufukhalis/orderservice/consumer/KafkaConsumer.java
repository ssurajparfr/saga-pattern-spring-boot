package io.github.ufukhalis.orderservice.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ufukhalis.orderservice.model.OrderDTO;
import io.github.ufukhalis.orderservice.repository.OrderRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.io.IOException;

@Component
public class KafkaConsumer {
    private static final Logger logger = LoggerFactory.getLogger(KafkaConsumer.class);
    private final KafkaTemplate<String, String> template;
    private final OrderRepository orderRepository;
    private final ObjectMapper objectMapper;

    public KafkaConsumer(KafkaTemplate<String, String> template, OrderRepository orderRepository,
                         ObjectMapper objectMapper) {
        this.template = template;
        this.orderRepository = orderRepository;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(id = "payment", topics = "order-result-topic", groupId = "order-service")
    public void onOrderResultEventReceived(String message) {
        OrderDTO order = fromJson(message);
        logger.info("Order result received {}", order);

        if ("REJECT".equals(order.getOrderStatus())) {
            order.setOrderStatus("ROLLBACK");
            String newMessage = toJson(order);
            order.setOrderStatus("CANCELLED");
            orderRepository.save(order);
            template.send("order-topic", order.getOrderId(), newMessage);
            logger.info("Order will be cancelled {}", order);
        } else if ("ACCEPT".equals(order.getOrderStatus())) {
            OrderDTO currentOrder = orderRepository.findById(order.getOrderId());
            if (currentOrder == null) {
                logger.warn("Ignoring result for unknown order {}", order.getOrderId());
                return;
            }

            if ("NEW".equals(currentOrder.getOrderStatus())) {
                order.setOrderStatus("WAITING");
                orderRepository.save(order);
                logger.info("Order is waiting {}", order);
            } else if ("WAITING".equals(currentOrder.getOrderStatus())) {
                order.setOrderStatus("COMPLETED");
                orderRepository.save(order);
                template.send("order-topic", order.getOrderId(), toJson(order));
                logger.info("Order is completed {}", order);
            } else {
                logger.info("Order cancelled {}", order);
            }
        }
    }

    private OrderDTO fromJson(String message) {
        try {
            return objectMapper.readValue(message, OrderDTO.class);
        } catch (IOException e) {
            throw new IllegalArgumentException("Could not deserialize order result", e);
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
