package com.backendbadi.kitchen;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;

import com.backendbadi.kitchen.kitchen.KitchenBoard;
import com.backendbadi.kitchen.messaging.KafkaTopicConfig;
import com.backendbadi.kitchen.messaging.OrderPlacedEvent;
import com.backendbadi.kitchen.messaging.OrderProducer;
import com.backendbadi.kitchen.model.KitchenTicket;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.springframework.test.context.TestPropertySource;

/**
 * End to end with a REAL Kafka broker running inside the test (@EmbeddedKafka, no Docker):
 * producer → topic → @KafkaListener → kitchen board.
 */
@SpringBootTest
@EmbeddedKafka(partitions = 3, topics = KafkaTopicConfig.ORDERS_TOPIC)
@TestPropertySource(properties = "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}")
class KitchenFlowIntegrationTest {

    @Autowired
    private OrderProducer producer;

    @Autowired
    private KitchenBoard board;

    @Autowired
    private KafkaListenerEndpointRegistry registry;

    @BeforeEach
    void waitUntilKitchenIsReady() {
        // Don't send before the consumer group "kitchen" owns all 3 partitions
        for (MessageListenerContainer container : registry.getListenerContainers()) {
            ContainerTestUtils.waitForAssignment(container, 3);
        }
    }

    @Test
    void kitchenCooksTheOrderFromKafka() {
        producer.send(new OrderPlacedEvent("T-100", "Ravi", "Masala Dosa", 2));

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
            KitchenTicket ticket = board.find("T-100").orElseThrow();
            assertThat(ticket.status()).isEqualTo("COOKING");
            assertThat(ticket.item()).isEqualTo("Masala Dosa");
        });
    }

    @Test
    void sameCustomerAlwaysLandsInTheSamePartition() {
        producer.send(new OrderPlacedEvent("T-201", "Sita", "Idli", 1));
        producer.send(new OrderPlacedEvent("T-202", "Sita", "Vada", 2));
        producer.send(new OrderPlacedEvent("T-203", "Sita", "Upma", 1));

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
            int first = board.find("T-201").orElseThrow().partition();
            assertThat(board.find("T-202").orElseThrow().partition()).isEqualTo(first);
            assertThat(board.find("T-203").orElseThrow().partition()).isEqualTo(first);
            // ...and in order: offsets grow
            assertThat(board.find("T-202").orElseThrow().offset())
                    .isGreaterThan(board.find("T-201").orElseThrow().offset());
        });
    }
}
