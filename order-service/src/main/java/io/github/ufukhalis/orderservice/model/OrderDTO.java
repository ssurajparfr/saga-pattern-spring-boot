package io.github.ufukhalis.orderservice.model;

public class OrderDTO {
    private String orderId;
    private String userId;
    private String productId;
    private int productCount;
    private double productPrice;
    private String orderStatus;
    private String sourceService;

    public OrderDTO() {
    }

    public OrderDTO(String orderId, String userId, String productId, int productCount,
                    double productPrice, String orderStatus, String sourceService) {
        this.orderId = orderId;
        this.userId = userId;
        this.productId = productId;
        this.productCount = productCount;
        this.productPrice = productPrice;
        this.orderStatus = orderStatus;
        this.sourceService = sourceService;
    }

    public String getOrderId() { return orderId; }
    public void setOrderId(String orderId) { this.orderId = orderId; }
    public String getUserId() { return userId; }
    public void setUserId(String userId) { this.userId = userId; }
    public String getProductId() { return productId; }
    public void setProductId(String productId) { this.productId = productId; }
    public int getProductCount() { return productCount; }
    public void setProductCount(int productCount) { this.productCount = productCount; }
    public double getProductPrice() { return productPrice; }
    public void setProductPrice(double productPrice) { this.productPrice = productPrice; }
    public String getOrderStatus() { return orderStatus; }
    public void setOrderStatus(String orderStatus) { this.orderStatus = orderStatus; }
    public String getSourceService() { return sourceService; }
    public void setSourceService(String sourceService) { this.sourceService = sourceService; }
}
