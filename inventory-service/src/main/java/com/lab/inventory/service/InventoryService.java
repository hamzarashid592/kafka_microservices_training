package com.lab.inventory.service;

import com.lab.events.InventoryFailedEvent;
import com.lab.events.InventoryReservedEvent;
import com.lab.events.OrderCreatedEvent;
import com.lab.inventory.model.Inventory;
import com.lab.inventory.model.InventoryRepository;
import com.lab.inventory.model.ProcessedEvent;
import com.lab.inventory.model.ProcessedEventRepository;
import com.lab.inventory.producer.InventoryEventProducer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class InventoryService {

    private final InventoryRepository inventoryRepository;
    private final ProcessedEventRepository processedEventRepository;
    private final InventoryEventProducer eventProducer;

    /**
     * Core business logic for an OrderCreatedEvent.
     *
     * IDEMPOTENCY: We check processedEventRepository first. If we've already handled
     * this event ID, we skip. This handles Kafka's at-least-once delivery guarantee.
     */
    @Transactional
    public void handleOrderCreated(OrderCreatedEvent event) {
        // Idempotency check
        if (processedEventRepository.existsById(event.getEventId())) {
            log.info("Event already processed, skipping eventId={}", event.getEventId());
            return;
        }

        Optional<Inventory> inventoryOpt = inventoryRepository.findById(event.getProductId());

        if (inventoryOpt.isEmpty()) {
            log.warn("Product not found productId={} — publishing failure", event.getProductId());
            eventProducer.publishFailed(InventoryFailedEvent.builder()
                    .eventId(UUID.randomUUID().toString())
                    .orderId(event.getOrderId())
                    .productId(event.getProductId())
                    .reason("Product not found")
                    .failedAt(Instant.now())
                    .build());
            markProcessed(event.getEventId());
            return;
        }

        Inventory inventory = inventoryOpt.get();
        if (inventory.getAvailableQuantity() < event.getQuantity()) {
            log.warn("Insufficient stock productId={} available={} requested={}",
                    event.getProductId(), inventory.getAvailableQuantity(), event.getQuantity());
            eventProducer.publishFailed(InventoryFailedEvent.builder()
                    .eventId(UUID.randomUUID().toString())
                    .orderId(event.getOrderId())
                    .productId(event.getProductId())
                    .reason("Insufficient stock")
                    .failedAt(Instant.now())
                    .build());
            markProcessed(event.getEventId());
            return;
        }

        // Reserve stock
        inventory.setAvailableQuantity(inventory.getAvailableQuantity() - event.getQuantity());
        inventoryRepository.save(inventory);

        eventProducer.publishReserved(InventoryReservedEvent.builder()
                .eventId(UUID.randomUUID().toString())
                .orderId(event.getOrderId())
                .productId(event.getProductId())
                .reservedQuantity(event.getQuantity())
                .reservedAt(Instant.now())
                .build());

        markProcessed(event.getEventId());
        log.info("Reserved {} units of {} for order {}",
                event.getQuantity(), event.getProductId(), event.getOrderId());
    }

    private void markProcessed(String eventId) {
        processedEventRepository.save(new ProcessedEvent(eventId, Instant.now()));
    }
}
