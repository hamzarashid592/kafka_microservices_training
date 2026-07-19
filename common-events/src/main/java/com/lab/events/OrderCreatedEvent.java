package com.lab.events;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Event published by Order Service when a new order is created.
 * Consumed by Inventory Service and Notification Service.
 *
 * INTERVIEW NOTE: In production you'd use a schema registry (Confluent, Avro/Protobuf)
 * to version these contracts. For this lab, we ship them as a shared library —
 * which is a debated pattern in microservices (tight coupling on schema changes).
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class OrderCreatedEvent {
    private String eventId;          // For idempotency on consumer side
    private String orderId;
    private String customerId;
    private String productId;
    private int quantity;
    private BigDecimal totalPrice;
    private Instant createdAt;
}
