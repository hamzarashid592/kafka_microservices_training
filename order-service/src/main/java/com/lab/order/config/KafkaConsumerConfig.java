package com.lab.order.config;

import com.lab.events.InventoryFailedEvent;
import com.lab.events.InventoryReservedEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JsonDeserializer;

import java.util.HashMap;
import java.util.Map;

/**
 * KAFKA CONSUMER CONFIG — the order service listens for inventory events.
 *
 * Key concepts to know for interviews:
 *  - group.id                : Consumers with same group.id share the partitions (load balancing).
 *                              Different group.id = each group gets its own copy (pub-sub).
 *  - auto.offset.reset       : Where to start if no committed offset (earliest/latest).
 *  - enable.auto.commit=false: We commit manually (or Spring commits after listener returns
 *                              successfully). Auto-commit can cause message loss.
 *  - ErrorHandlingDeserializer: Wraps deserialization so a poison message doesn't kill
 *                               the consumer thread.
 */
@EnableKafka
@Configuration
public class KafkaConsumerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    private Map<String, Object> baseConsumerProps(String groupId) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
        props.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, JsonDeserializer.class);
        props.put(JsonDeserializer.TRUSTED_PACKAGES, "com.lab.events");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        return props;
    }

    // Factory for InventoryReservedEvent listener
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, InventoryReservedEvent> reservedListenerFactory() {
        Map<String, Object> props = baseConsumerProps("order-service-reserved");
        props.put(JsonDeserializer.VALUE_DEFAULT_TYPE, InventoryReservedEvent.class.getName());
        ConsumerFactory<String, InventoryReservedEvent> cf = new DefaultKafkaConsumerFactory<>(props);
        ConcurrentKafkaListenerContainerFactory<String, InventoryReservedEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(cf);
        return factory;
    }

    // Factory for InventoryFailedEvent listener
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, InventoryFailedEvent> failedListenerFactory() {
        Map<String, Object> props = baseConsumerProps("order-service-failed");
        props.put(JsonDeserializer.VALUE_DEFAULT_TYPE, InventoryFailedEvent.class.getName());
        ConsumerFactory<String, InventoryFailedEvent> cf = new DefaultKafkaConsumerFactory<>(props);
        ConcurrentKafkaListenerContainerFactory<String, InventoryFailedEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(cf);
        return factory;
    }
}
