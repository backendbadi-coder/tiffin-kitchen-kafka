package com.backendbadi.kitchen.kitchen;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

import com.backendbadi.kitchen.messaging.OrderPlacedEvent;
import com.backendbadi.kitchen.model.KitchenTicket;

import org.springframework.stereotype.Component;

/** The kitchen's whiteboard: which orders are cooking, and where each came from in Kafka. In memory. */
@Component
public class KitchenBoard {

    private final Map<String, KitchenTicket> tickets = new ConcurrentHashMap<>();

    public void startCooking(OrderPlacedEvent event, int partition, long offset) {
        tickets.put(event.orderId(), new KitchenTicket(event.orderId(), event.customerName(), event.item(),
                event.quantity(), "COOKING", partition, offset));
    }

    public Optional<KitchenTicket> find(String orderId) {
        return Optional.ofNullable(tickets.get(orderId));
    }

    public List<KitchenTicket> all() {
        return tickets.values().stream()
                .sorted(Comparator.comparingInt(KitchenTicket::partition).thenComparingLong(KitchenTicket::offset))
                .toList();
    }
}
