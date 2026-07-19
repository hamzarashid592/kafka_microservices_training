package com.lab.inventory.model;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

/**
 * Tracks event IDs we've already processed to make consumers idempotent.
 *
 * INTERVIEW: This is a common pattern for handling at-least-once delivery.
 * Alternatives:
 *   - Use Kafka transactions + exactly-once semantics (complex)
 *   - Use business-level idempotency (e.g., check current state before applying change)
 */
@Entity
@Table(name = "processed_events")
@Data
@NoArgsConstructor
@AllArgsConstructor
public class ProcessedEvent {
    @Id
    private String eventId;
    private Instant processedAt;
}
