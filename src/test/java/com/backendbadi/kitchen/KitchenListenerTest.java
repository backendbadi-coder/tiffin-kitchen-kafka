package com.backendbadi.kitchen;

import static org.assertj.core.api.Assertions.assertThat;

import com.backendbadi.kitchen.kitchen.KitchenBoard;
import com.backendbadi.kitchen.messaging.KitchenListener;
import com.backendbadi.kitchen.messaging.OrderPlacedEvent;
import com.backendbadi.kitchen.model.KitchenTicket;

import org.junit.jupiter.api.Test;

/** The listener is a plain method: test it without Kafka. */
class KitchenListenerTest {

    @Test
    void receivedOrderGoesOnTheBoardWithItsKafkaPosition() {
        KitchenBoard board = new KitchenBoard();
        KitchenListener listener = new KitchenListener(board);

        listener.onOrderPlaced(new OrderPlacedEvent("T-7", "Ravi", "Pesarattu", 1), 2, 41L);

        KitchenTicket ticket = board.find("T-7").orElseThrow();
        assertThat(ticket.status()).isEqualTo("COOKING");
        assertThat(ticket.partition()).isEqualTo(2);
        assertThat(ticket.offset()).isEqualTo(41L);
    }
}
