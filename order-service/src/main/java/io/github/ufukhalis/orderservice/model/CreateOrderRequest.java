package io.github.ufukhalis.orderservice.model;

import java.math.BigDecimal;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;

public record CreateOrderRequest(String userId, String productId, @JsonDeserialize(using = PriceDeserializer.class) BigDecimal productPrice, int productCount) {
}
