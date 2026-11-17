package io.github.ufukhalis.orderservice.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ufukhalis.orderservice.model.CreateOrderRequest;
import io.github.ufukhalis.orderservice.model.OrderDTO;
import io.github.ufukhalis.orderservice.repository.OrderRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.UUID;

@Service
public class OrderService {
    private static final Logger logger = LoggerFactory.getLogger(OrderService.class);
    private final OrderRepository orderRepository;
    private final OutboxDispatcher dispatcher;
    private final ObjectMapper objectMapper;
    private final java.util.concurrent.atomic.AtomicInteger dispatchRequests = new java.util.concurrent.atomic.AtomicInteger();

    public OrderService(OrderRepository orderRepository, KafkaTemplate<String, String> template,
                        ObjectMapper objectMapper) {
        this.orderRepository = orderRepository;
        this.dispatcher = new OutboxDispatcher(orderRepository, template);
        this.objectMapper = objectMapper;
    }

    public void createOrder(CreateOrderRequest request) {
        OrderDTO order = new OrderDTO(UUID.randomUUID().toString(), request.userId(), request.productId(),
                request.productCount(), request.productPrice(), "NEW", "order-service");
        orderRepository.createWithIntent(order, "order-topic", toJson(order));
        requestDispatch();
        logger.info("Order created correlation={}", order.getOrderId());
    }

    public void requestDispatch() {
        if (dispatchRequests.getAndIncrement() == 0) {
            Thread.ofVirtual().start(() -> {
                int processed = 1;
                do {
                    dispatcher.dispatch();
                    processed = dispatchRequests.addAndGet(-processed);
                } while (processed != 0);
            });
        }
    }

    public List<OrderDTO> getOrders() {
        return orderRepository.findAll();
    }

    @Scheduled(initialDelay = 1000, fixedDelay = 30000)
    public void recoverPending() {
        dispatcher.dispatch();
    }

    private String toJson(OrderDTO order) {
        try {
            return objectMapper.writeValueAsString(order);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Could not serialize order " + order.getOrderId(), e);
        }
    }
}
