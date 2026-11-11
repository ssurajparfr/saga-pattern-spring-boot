package io.github.ufukhalis.orderservice.controller;

import io.github.ufukhalis.orderservice.model.CreateOrderRequest;
import io.github.ufukhalis.orderservice.model.OrderDTO;
import io.github.ufukhalis.orderservice.model.PriceRules;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.http.HttpStatus;
import io.github.ufukhalis.orderservice.service.OrderService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
public class OrderController {
    private final OrderService orderService;

    public OrderController(OrderService orderService) {
        this.orderService = orderService;
    }

    @PostMapping("/v1/order")
    public void createOrder(@RequestBody CreateOrderRequest order) {
        if (!PriceRules.valid(order.productPrice())) throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid price");
        orderService.createOrder(order);
    }

    @GetMapping("/v1/order")
    public List<OrderDTO> getOrders() {
        return orderService.getOrders();
    }
}
