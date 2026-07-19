package com.lab.order.service;

import com.lab.events.OrderCreatedEvent;
import com.lab.order.dto.CreateOrderRequest;
import com.lab.order.model.Order;
import com.lab.order.model.OrderRepository;
import com.lab.order.model.OrderStatus;
import com.lab.order.producer.OrderEventProducer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderService {

    private final OrderRepository orderRepository;
    private final OrderEventProducer orderEventProducer;

    @Transactional
    public Order createOrder(CreateOrderRequest request) {
        String orderId = UUID.randomUUID().toString();
        BigDecimal totalPrice = request.getUnitPrice().multiply(BigDecimal.valueOf(request.getQuantity()));

        Order order = Order.builder()
                .orderId(orderId)
                .customerId(request.getCustomerId())
                .productId(request.getProductId())
                .quantity(request.getQuantity())
                .totalPrice(totalPrice)
                .status(OrderStatus.PENDING)
                .createdAt(Instant.now())
                .updatedAt(Instant.now())
                .build();

        orderRepository.save(order);
        log.info("Order created and saved orderId={}", orderId);

        // Publish event — the inventory service will consume this asynchronously
        OrderCreatedEvent event = OrderCreatedEvent.builder()
                .eventId(UUID.randomUUID().toString())
                .orderId(orderId)
                .customerId(order.getCustomerId())
                .productId(order.getProductId())
                .quantity(order.getQuantity())
                .totalPrice(order.getTotalPrice())
                .createdAt(order.getCreatedAt())
                .build();
        orderEventProducer.publishOrderCreated(event);

        return order;
    }

    @Transactional
    public void markConfirmed(String orderId) {
        Optional<Order> opt = orderRepository.findById(orderId);
        if (opt.isEmpty()) {
            log.warn("Cannot confirm — order not found orderId={}", orderId);
            return;
        }
        Order order = opt.get();
        // Idempotency check — if already confirmed, skip. Important because Kafka is
        // at-least-once by default, so the same event may be delivered more than once.
        if (order.getStatus() == OrderStatus.CONFIRMED) {
            log.info("Order already CONFIRMED, skipping orderId={}", orderId);
            return;
        }
        order.setStatus(OrderStatus.CONFIRMED);
        order.setUpdatedAt(Instant.now());
        orderRepository.save(order);
        log.info("Order marked CONFIRMED orderId={}", orderId);
    }

    @Transactional
    public void markCancelled(String orderId, String reason) {
        Optional<Order> opt = orderRepository.findById(orderId);
        if (opt.isEmpty()) {
            log.warn("Cannot cancel — order not found orderId={}", orderId);
            return;
        }
        Order order = opt.get();
        if (order.getStatus() == OrderStatus.CANCELLED) {
            log.info("Order already CANCELLED, skipping orderId={}", orderId);
            return;
        }
        order.setStatus(OrderStatus.CANCELLED);
        order.setUpdatedAt(Instant.now());
        orderRepository.save(order);
        log.info("Order marked CANCELLED orderId={} reason={}", orderId, reason);
    }

    public Optional<Order> findById(String orderId) {
        return orderRepository.findById(orderId);
    }
}
