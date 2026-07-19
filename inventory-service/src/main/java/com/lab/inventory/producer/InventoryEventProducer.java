package com.lab.inventory.producer;

import com.lab.events.InventoryFailedEvent;
import com.lab.events.InventoryReservedEvent;
import com.lab.events.Topics;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * ============================================================
 *  TODO #4 (5 min) — Publish inventory events
 * ============================================================
 *
 * Fill in both methods below. Each should:
 *   1. Send the event to the correct topic (see Topics constants).
 *   2. Use event.getOrderId() as the message KEY (for partition ordering).
 *   3. Log the outcome (success + partition/offset, or error).
 *
 * INTERVIEW Q: "Why use orderId as the key?"
 *   -> All events for the same order land on the same partition, which means
 *      they're processed in order by the same consumer instance.
 *      Kafka only guarantees ordering WITHIN a partition, not across a topic.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class InventoryEventProducer {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public void publishReserved(InventoryReservedEvent event) {
        // TODO #4a: send to Topics.INVENTORY_RESERVED with orderId as key
        throw new UnsupportedOperationException("TODO #4a");
    }

    public void publishFailed(InventoryFailedEvent event) {
        // TODO #4b: send to Topics.INVENTORY_FAILED with orderId as key
        throw new UnsupportedOperationException("TODO #4b");
    }
}
