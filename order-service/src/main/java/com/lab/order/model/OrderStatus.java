package com.lab.order.model;

public enum OrderStatus {
    PENDING,     // Just created, waiting for inventory
    CONFIRMED,   // Inventory reserved
    CANCELLED    // Inventory reservation failed
}
