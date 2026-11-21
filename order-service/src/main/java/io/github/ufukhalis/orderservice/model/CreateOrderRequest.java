package io.github.ufukhalis.orderservice.model;

import java.math.BigDecimal;
import tools.jackson.databind.annotation.JsonDeserialize;

public record CreateOrderRequest(String userId, String productId, @JsonDeserialize(using = PriceDeserializer.class) BigDecimal productPrice, Integer productCount) {
    public CreateOrderRequest {
        if (productCount == null) productCount = 0;
    }
}
