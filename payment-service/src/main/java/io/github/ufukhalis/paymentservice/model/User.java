package io.github.ufukhalis.paymentservice.model;

import java.math.BigDecimal;

public class User {
    private final String id;
    private final String name;
    private BigDecimal availableAmount;
    private BigDecimal reservedAmount;

    public User(String id, String name, BigDecimal availableAmount, BigDecimal reservedAmount) {
        this.id = id;
        this.name = name;
        this.availableAmount = availableAmount;
        this.reservedAmount = reservedAmount;
    }

    public String getId() { return id; }
    public String getName() { return name; }
    public BigDecimal getAvailableAmount() { return availableAmount; }
    public void setAvailableAmount(BigDecimal availableAmount) { this.availableAmount = availableAmount; }
    public BigDecimal getReservedAmount() { return reservedAmount; }
    public void setReservedAmount(BigDecimal reservedAmount) { this.reservedAmount = reservedAmount; }
}
