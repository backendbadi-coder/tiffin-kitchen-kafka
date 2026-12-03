package com.backendbadi.kitchen.messaging;

import com.backendbadi.kitchen.kitchen.KitchenBoard;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

/** The kitchen side: a consumer in group "kitchen" reads orders from the topic. */
@Component
public class KitchenListener {

    private static final Logger log = LoggerFactory.getLogger(KitchenListener.class);

    private final KitchenBoard board;

    public KitchenListener(KitchenBoard board) {
        this.board = board;
    }

    @KafkaListener(topics = KafkaTopicConfig.ORDERS_TOPIC, groupId = "kitchen")
    public void onOrderPlaced(@Payload OrderPlacedEvent event,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset) {
        log.info("Kitchen received order {} ({} x {} for {}) from partition {} offset {}", event.orderId(),
                event.quantity(), event.item(), event.customerName(), partition, offset);
        board.startCooking(event, partition, offset);
    }
}
