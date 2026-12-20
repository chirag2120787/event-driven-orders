package io.github.chirag2120787.eventdriven.order.api;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.BDDMockito.given;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import io.github.chirag2120787.eventdriven.order.application.OrderNotFoundException;
import io.github.chirag2120787.eventdriven.order.application.OrderService;
import io.github.chirag2120787.eventdriven.order.application.PlaceOrderCommand;
import io.github.chirag2120787.eventdriven.order.domain.Order;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(OrderController.class)
class OrderControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private OrderService orderService;

    @Test
    void createReturnsAcceptedPendingOrderWithLocation() throws Exception {
        Order order = Order.place("customer-1", new BigDecimal("49.90"), "EUR", Instant.parse("2026-01-01T10:00:00Z"));
        given(orderService.placeOrder(any(PlaceOrderCommand.class))).willReturn(order);

        mockMvc.perform(post("/api/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"customerId": "customer-1", "amount": 49.90, "currency": "EUR"}
                                """))
                .andExpect(status().isAccepted())
                .andExpect(header().string("Location", "/api/orders/" + order.getId()))
                .andExpect(jsonPath("$.status").value("PENDING"))
                .andExpect(jsonPath("$.amount").value(49.90));
    }

    @Test
    void createRejectsInvalidRequestWithProblemDetail() throws Exception {
        mockMvc.perform(post("/api/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"customerId": "", "amount": -5, "currency": "euro"}
                                """))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.title").value("Bad Request"))
                .andExpect(jsonPath("$.errors.customerId").value("must not be blank"))
                .andExpect(jsonPath("$.errors.amount").exists())
                .andExpect(jsonPath("$.errors.currency").value("must be an ISO 4217 code like EUR"));
    }

    @Test
    void getUnknownOrderReturnsNotFound() throws Exception {
        UUID orderId = UUID.randomUUID();
        given(orderService.getOrder(orderId)).willThrow(new OrderNotFoundException(orderId));

        mockMvc.perform(get("/api/orders/{id}", orderId))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.detail").value("Order " + orderId + " not found"));
    }
}
