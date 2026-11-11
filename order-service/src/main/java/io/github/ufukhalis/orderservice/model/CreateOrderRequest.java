package io.github.ufukhalis.orderservice.model;

public record CreateOrderRequest(String userId, String productId, double productPrice, int productCount) {
}
