# Solutions

**Look at these only after you've genuinely tried each TODO.** The learning is in the wiring, not the code.

---

## TODO #1 — InventoryReserved listener (order-service)

```java
@KafkaListener(topics = Topics.INVENTORY_RESERVED, containerFactory = "reservedListenerFactory")
public void onInventoryReserved(InventoryReservedEvent event) {
    log.info("Received InventoryReservedEvent orderId={}", event.getOrderId());
    orderService.markConfirmed(event.getOrderId());
}
```

## TODO #2 — InventoryFailed listener (order-service)

```java
@KafkaListener(topics = Topics.INVENTORY_FAILED, containerFactory = "failedListenerFactory")
public void onInventoryFailed(InventoryFailedEvent event) {
    log.info("Received InventoryFailedEvent orderId={} reason={}", event.getOrderId(), event.getReason());
    orderService.markCancelled(event.getOrderId(), event.getReason());
}
```

## TODO #3 — Retries + DLT (inventory-service KafkaConfig)

Uncomment the block. Final version:

```java
DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(kafkaTemplate);
DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, new FixedBackOff(1000L, 3L));
errorHandler.addNotRetryableExceptions(IllegalArgumentException.class);
factory.setCommonErrorHandler(errorHandler);
```

To test: throw a `RuntimeException` in `InventoryService.handleOrderCreated` on a specific product ID, send an order, watch Kafka UI — you should see 3 retries in the container logs, then a message appear in `order.created.DLT`.

## TODO #4 — Publish inventory events

```java
public void publishReserved(InventoryReservedEvent event) {
    kafkaTemplate.send(Topics.INVENTORY_RESERVED, event.getOrderId(), event)
        .whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("Published InventoryReservedEvent orderId={} partition={} offset={}",
                    event.getOrderId(),
                    result.getRecordMetadata().partition(),
                    result.getRecordMetadata().offset());
            } else {
                log.error("Failed to publish InventoryReservedEvent orderId={}", event.getOrderId(), ex);
            }
        });
}

public void publishFailed(InventoryFailedEvent event) {
    kafkaTemplate.send(Topics.INVENTORY_FAILED, event.getOrderId(), event)
        .whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("Published InventoryFailedEvent orderId={} partition={} offset={}",
                    event.getOrderId(),
                    result.getRecordMetadata().partition(),
                    result.getRecordMetadata().offset());
            } else {
                log.error("Failed to publish InventoryFailedEvent orderId={}", event.getOrderId(), ex);
            }
        });
}
```

## TODO #5 — OrderCreated listener (inventory-service)

Basic:
```java
@KafkaListener(topics = Topics.ORDER_CREATED, containerFactory = "orderKafkaListenerContainerFactory")
public void onOrderCreated(OrderCreatedEvent event) {
    log.info("Received OrderCreatedEvent orderId={}", event.getOrderId());
    inventoryService.handleOrderCreated(event);
}
```

Interview-worthy version (with Kafka metadata):
```java
@KafkaListener(topics = Topics.ORDER_CREATED, containerFactory = "orderKafkaListenerContainerFactory")
public void onOrderCreated(
        @Payload OrderCreatedEvent event,
        @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
        @Header(KafkaHeaders.OFFSET) long offset) {
    log.info("Received OrderCreatedEvent orderId={} partition={} offset={}",
            event.getOrderId(), partition, offset);
    inventoryService.handleOrderCreated(event);
}
```
Add imports: `org.springframework.messaging.handler.annotation.Header`, `Payload`; `org.springframework.kafka.support.KafkaHeaders`.
