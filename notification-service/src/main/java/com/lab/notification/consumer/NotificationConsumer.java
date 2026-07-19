package com.lab.notification.consumer;

import com.lab.events.InventoryFailedEvent;
import com.lab.events.InventoryReservedEvent;
import com.lab.events.OrderCreatedEvent;
import com.lab.events.Topics;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * NOTE — this service uses a DIFFERENT group.id ("notification-service") than
 * inventory-service. That means BOTH services get their own copy of every message
 * on the order.created topic. This is the classic pub-sub pattern in Kafka:
 *   - Same group.id -> load balancing (each message goes to ONE consumer in the group)
 *   - Different group.id -> pub-sub (each group gets ALL messages)
 *
 * This is a very common interview question.
 */
@Slf4j
@Component
public class NotificationConsumer {

    @KafkaListener(topics = Topics.ORDER_CREATED, groupId = "notification-service")
    public void onOrderCreated(OrderCreatedEvent event) {
        log.info("📧 [Notification] Email to customer {}: Your order {} is being processed.",
                event.getCustomerId(), event.getOrderId());
    }

    @KafkaListener(topics = Topics.INVENTORY_RESERVED, groupId = "notification-service",
                   containerFactory = "reservedFactory")
    public void onInventoryReserved(InventoryReservedEvent event) {
        log.info("📧 [Notification] Order {} CONFIRMED — {} units of {} reserved.",
                event.getOrderId(), event.getReservedQuantity(), event.getProductId());
    }

    @KafkaListener(topics = Topics.INVENTORY_FAILED, groupId = "notification-service",
                   containerFactory = "failedFactory")
    public void onInventoryFailed(InventoryFailedEvent event) {
        log.info("📧 [Notification] Order {} CANCELLED. Reason: {}",
                event.getOrderId(), event.getReason());
    }
}
