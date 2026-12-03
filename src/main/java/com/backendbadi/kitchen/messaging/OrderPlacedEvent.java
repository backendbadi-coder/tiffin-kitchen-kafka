package com.backendbadi.kitchen.messaging;

/** The event the counter publishes to Kafka. Sent as JSON. */
public record OrderPlacedEvent(String orderId, String customerName, String item, int quantity) {
}
