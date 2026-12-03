package com.backendbadi.kitchen.controller;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import com.backendbadi.kitchen.kitchen.KitchenBoard;
import com.backendbadi.kitchen.messaging.OrderPlacedEvent;
import com.backendbadi.kitchen.messaging.OrderProducer;
import com.backendbadi.kitchen.model.KitchenTicket;
import com.backendbadi.kitchen.model.OrderRequest;

import jakarta.validation.Valid;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class OrderController {

    private final OrderProducer producer;

    private final KitchenBoard board;

    private final AtomicInteger sequence = new AtomicInteger();

    public OrderController(OrderProducer producer, KitchenBoard board) {
        this.producer = producer;
        this.board = board;
    }

    /** The counter: 202 ACCEPTED, because the kitchen cooks asynchronously via Kafka. */
    @PostMapping("/api/orders")
    public ResponseEntity<Map<String, String>> placeOrder(@Valid @RequestBody OrderRequest request) {
        String orderId = "T-" + sequence.incrementAndGet();
        producer.send(new OrderPlacedEvent(orderId, request.customerName().trim(), request.item().trim(),
                request.quantity()));
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(Map.of("orderId", orderId, "status", "PLACED"));
    }

    /** The kitchen board: every ticket with its partition and offset. */
    @GetMapping("/api/kitchen/board")
    public List<KitchenTicket> board() {
        return board.all();
    }

    @GetMapping("/api/kitchen/board/{orderId}")
    public ResponseEntity<KitchenTicket> ticket(@PathVariable String orderId) {
        return ResponseEntity.of(board.find(orderId));
    }
}
