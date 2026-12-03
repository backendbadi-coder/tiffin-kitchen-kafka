package com.backendbadi.kitchen.messaging;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/** The counter side: publishes "order placed" events to Kafka. */
@Component
public class OrderProducer {

    private static final Logger log = LoggerFactory.getLogger(OrderProducer.class);

    private final KafkaTemplate<String, OrderPlacedEvent> kafkaTemplate;

    public OrderProducer(KafkaTemplate<String, OrderPlacedEvent> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void send(OrderPlacedEvent event) {
        // KEY = customer name → all orders of one customer land in the SAME partition, in order.
        kafkaTemplate.send(KafkaTopicConfig.ORDERS_TOPIC, event.customerName(), event)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Counter → Kafka FAILED for order {}", event.orderId(), ex);
                    }
                    else if (result != null) {
                        log.info("Counter → Kafka: order {} (key={}) stored in partition {} at offset {}",
                                event.orderId(), event.customerName(), result.getRecordMetadata().partition(),
                                result.getRecordMetadata().offset());
                    }
                });
    }
}
