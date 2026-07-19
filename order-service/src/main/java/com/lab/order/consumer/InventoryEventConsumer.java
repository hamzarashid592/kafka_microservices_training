package com.lab.order.consumer;

import com.lab.events.InventoryFailedEvent;
import com.lab.events.InventoryReservedEvent;
import com.lab.events.Topics;
import com.lab.order.service.OrderService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Consumer that listens to inventory events and updates order status.
 * This closes the Saga loop.
 *
 * ============================================================
 *  TODO #1 (5 min) — Implement the InventoryReservedEvent listener
 *  Goal: understand @KafkaListener basics and consumer group semantics.
 * ============================================================
 *
 * Steps:
 *   1. Add @KafkaListener with:
 *        - topics = Topics.INVENTORY_RESERVED
 *        - containerFactory = "reservedListenerFactory"
 *   2. Call orderService.markConfirmed(event.getOrderId())
 *   3. Log the event
 *
 * INTERVIEW Q you should be able to answer after doing this:
 *   - What happens if this listener throws an exception? (Default: message is retried,
 *     then goes to configured error handler / DLT.)
 *   - Why do we use containerFactory here instead of relying on default?
 *     (Different event types need different deserializers.)
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class InventoryEventConsumer {

    private final OrderService orderService;

    // TODO #1: add @KafkaListener annotation
    public void onInventoryReserved(InventoryReservedEvent event) {
        // TODO #1: implement
        throw new UnsupportedOperationException("TODO #1: Implement this listener");
    }


    /**
     * ============================================================
     *  TODO #2 (5 min) — Implement the InventoryFailedEvent listener
     * ============================================================
     *
     * Steps:
     *   1. Add @KafkaListener with:
     *        - topics = Topics.INVENTORY_FAILED
     *        - containerFactory = "failedListenerFactory"
     *   2. Call orderService.markCancelled(event.getOrderId(), event.getReason())
     *   3. Log the event
     *
     * INTERVIEW NOTE — this is the "compensating transaction" in a choreography-based Saga.
     * The order was created optimistically; if inventory fails, we cancel it. Compare with
     * orchestration-based Saga (a central coordinator drives the flow).
     */
    // TODO #2: add @KafkaListener annotation
    public void onInventoryFailed(InventoryFailedEvent event) {
        // TODO #2: implement
        throw new UnsupportedOperationException("TODO #2: Implement this listener");
    }
}
