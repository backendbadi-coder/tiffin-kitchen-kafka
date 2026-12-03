package com.backendbadi.kitchen;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.Optional;

import com.backendbadi.kitchen.controller.OrderController;
import com.backendbadi.kitchen.kitchen.KitchenBoard;
import com.backendbadi.kitchen.messaging.OrderPlacedEvent;
import com.backendbadi.kitchen.messaging.OrderProducer;

import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

/** Web layer only: no Kafka. Producer and board are mocks. */
@WebMvcTest(OrderController.class)
class OrderControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private OrderProducer producer;

    @MockitoBean
    private KitchenBoard board;

    @Test
    void placingAnOrderReturns202AndSendsAnEvent() throws Exception {
        mockMvc.perform(post("/api/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"customerName":"Ravi","item":"Masala Dosa","quantity":2}
                                """))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.status").value("PLACED"));

        verify(producer).send(any(OrderPlacedEvent.class));
    }

    @Test
    void invalidOrderReturns400AndSendsNothing() throws Exception {
        mockMvc.perform(post("/api/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"customerName":"","item":"Idli","quantity":0}
                                """))
                .andExpect(status().isBadRequest());

        verify(producer, never()).send(any(OrderPlacedEvent.class));
    }

    @Test
    void unknownTicketReturns404() throws Exception {
        given(board.find("T-999")).willReturn(Optional.empty());

        mockMvc.perform(get("/api/kitchen/board/T-999")).andExpect(status().isNotFound());
    }
}
