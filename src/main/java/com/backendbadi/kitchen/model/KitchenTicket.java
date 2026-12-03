package com.backendbadi.kitchen.model;

/** One order on the kitchen board, with its Kafka position (partition + offset). */
public record KitchenTicket(String orderId, String customerName, String item, int quantity, String status,
        int partition, long offset) {
}
