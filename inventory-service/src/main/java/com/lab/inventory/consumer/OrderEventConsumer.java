package com.lab.inventory.consumer;

import com.lab.events.OrderCreatedEvent;
import com.lab.events.Topics;
import com.lab.inventory.service.InventoryService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * ============================================================
 *  TODO #5 (5 min) — Wire up the OrderCreated consumer
 * ============================================================
 *
 * Add @KafkaListener with:
 *   - topics = Topics.ORDER_CREATED
 *   - containerFactory = "orderKafkaListenerContainerFactory"
 *   - groupId = "inventory-service"  (or leave to inherit from container factory config)
 *
 * Body:
 *   - Log receipt (partition, offset would be great — inject @Header info)
 *   - Call inventoryService.handleOrderCreated(event)
 *
 * BONUS interview-worthy version — capture Kafka metadata:
 *
 *   @KafkaListener(topics = Topics.ORDER_CREATED, containerFactory = "orderKafkaListenerContainerFactory")
 *   public void onOrderCreated(
 *           @Payload OrderCreatedEvent event,
 *           @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
 *           @Header(KafkaHeaders.OFFSET) long offset) {
 *       log.info("Received order {} from partition {} offset {}", event.getOrderId(), partition, offset);
 *       inventoryService.handleOrderCreated(event);
 *   }
 *
 * INTERVIEW Q you should be able to answer after doing this:
 *   - How does Spring commit offsets? (After listener method returns successfully, by default.)
 *   - What if the method throws? (Retried per your DefaultErrorHandler config → then DLT.)
 *   - Can multiple instances of inventory-service run in parallel? (Yes — same group.id
 *     means they'll share partitions. Max parallelism = number of partitions.)
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OrderEventConsumer {

    private final InventoryService inventoryService;

    // TODO #5: add @KafkaListener
    public void onOrderCreated(OrderCreatedEvent event) {
        // TODO #5: implement
        throw new UnsupportedOperationException("TODO #5");
    }
}
