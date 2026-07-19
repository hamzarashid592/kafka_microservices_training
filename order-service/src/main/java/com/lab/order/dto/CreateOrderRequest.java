package com.lab.order.dto;

import lombok.Data;

import java.math.BigDecimal;

@Data
public class CreateOrderRequest {
    private String customerId;
    private String productId;
    private int quantity;
    private BigDecimal unitPrice;
}
