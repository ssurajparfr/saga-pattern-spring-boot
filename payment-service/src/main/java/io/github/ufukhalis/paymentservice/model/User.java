package io.github.ufukhalis.paymentservice.model;

public class User {
    private final String id;
    private final String name;
    private double availableAmount;
    private double reservedAmount;

    public User(String id, String name, double availableAmount, double reservedAmount) {
        this.id = id;
        this.name = name;
        this.availableAmount = availableAmount;
        this.reservedAmount = reservedAmount;
    }

    public String getId() { return id; }
    public String getName() { return name; }
    public double getAvailableAmount() { return availableAmount; }
    public void setAvailableAmount(double availableAmount) { this.availableAmount = availableAmount; }
    public double getReservedAmount() { return reservedAmount; }
    public void setReservedAmount(double reservedAmount) { this.reservedAmount = reservedAmount; }
}
