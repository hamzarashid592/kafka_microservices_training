package com.lab.events;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

/**
 * Event published by Inventory Service when stock reservation fails.
 * Part of the Saga pattern — Order Service will use this to cancel the order.
 *
 * INTERVIEW NOTE: This is a compensating event in choreography-based Saga.
 * Know the difference: choreography (events, decentralized) vs orchestration
 * (central coordinator like Camunda/Temporal).
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class InventoryFailedEvent {
    private String eventId;
    private String orderId;
    private String productId;
    private String reason;
    private Instant failedAt;
}
