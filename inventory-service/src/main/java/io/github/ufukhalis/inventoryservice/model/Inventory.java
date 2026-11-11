package io.github.ufukhalis.inventoryservice.model;

public class Inventory {
    private final String productId;
    private int availableItems;
    private int reservedItems;

    public Inventory(String productId, int availableItems, int reservedItems) {
        this.productId = productId;
        this.availableItems = availableItems;
        this.reservedItems = reservedItems;
    }

    public String getProductId() { return productId; }
    public int getAvailableItems() { return availableItems; }
    public void setAvailableItems(int availableItems) { this.availableItems = availableItems; }
    public int getReservedItems() { return reservedItems; }
    public void setReservedItems(int reservedItems) { this.reservedItems = reservedItems; }
}
