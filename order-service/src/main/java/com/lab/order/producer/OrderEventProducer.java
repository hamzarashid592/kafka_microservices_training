package com.lab.order.producer;

import com.lab.events.OrderCreatedEvent;
import com.lab.events.Topics;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;

@Slf4j
@Component
@RequiredArgsConstructor
public class OrderEventProducer {

    private final KafkaTemplate<String, OrderCreatedEvent> kafkaTemplate;

    /**
     * Publishes an OrderCreatedEvent to Kafka.
     *
     * INTERVIEW NOTE — why we use orderId as the message key:
     *  - Kafka guarantees ordering WITHIN a partition, not across topic.
     *  - Same key -> same partition -> events for the same order arrive in order.
     *  - Without a key, messages are round-robin distributed (order NOT guaranteed).
     */
    public void publishOrderCreated(OrderCreatedEvent event) {
        CompletableFuture<SendResult<String, OrderCreatedEvent>> future =
                kafkaTemplate.send(Topics.ORDER_CREATED, event.getOrderId(), event);

        future.whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("Published OrderCreatedEvent orderId={} partition={} offset={}",
                        event.getOrderId(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            } else {
                // In production: write to an outbox table so the message isn't lost.
                // See "Transactional Outbox pattern" — great interview talking point.
                log.error("Failed to publish OrderCreatedEvent orderId={}", event.getOrderId(), ex);
            }
        });
    }
}
