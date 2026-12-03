package com.backendbadi.kitchen.messaging;

import org.apache.kafka.clients.admin.NewTopic;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Creates the topic at startup. Spring Boot's auto-configured KafkaAdmin
 * finds every NewTopic bean and creates it on the broker if it doesn't exist.
 */
@Configuration(proxyBeanMethods = false)
public class KafkaTopicConfig {

    public static final String ORDERS_TOPIC = "tiffin.orders";

    @Bean
    NewTopic ordersTopic() {
        return TopicBuilder.name(ORDERS_TOPIC)
                .partitions(3)   // 3 "counters" the kitchen can read in parallel
                .replicas(1)     // single broker on our laptop
                .build();
    }
}
