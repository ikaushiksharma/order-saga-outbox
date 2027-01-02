package com.portfolio.saga.order.api;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.portfolio.saga.order.domain.Order;
import com.portfolio.saga.order.domain.OrderRepository;
import com.portfolio.saga.order.saga.OrderSagaOrchestrator;
import java.math.BigDecimal;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

class OrderControllerTest {

    private final OrderSagaOrchestrator saga = mock(OrderSagaOrchestrator.class);
    private final OrderRepository orders = mock(OrderRepository.class);
    private final MockMvc mvc = MockMvcBuilders.standaloneSetup(new OrderController(saga, orders)).build();

    @ParameterizedTest
    @ValueSource(strings = {
            "{\"sku\":\"A\",\"quantity\":-5,\"unitPrice\":10}",
            "{\"sku\":\"A\",\"quantity\":1}",
            "{\"sku\":\"\",\"quantity\":1,\"unitPrice\":10}"})
    @DisplayName("a bad order line is refused: a negative quantity would add stock")
    void rejectsInvalidLines(String line) throws Exception {
        mvc.perform(post("/api/orders").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"customerId\":\"c1\",\"currency\":\"USD\",\"lines\":[" + line + "]}"))
                .andExpect(status().isBadRequest());

        verify(saga, never()).startSaga(any(), any(), any(), any());
    }

    @Test
    @DisplayName("an idempotency key reused by another customer does not reveal the first order")
    void idempotencyKeyDoesNotLeakOrders() throws Exception {
        when(orders.findById("key-1")).thenReturn(Optional.of(
                Order.create("key-1", "c1", List.of(), BigDecimal.TEN, "USD")));

        String body = "{\"customerId\":\"%s\",\"currency\":\"USD\","
                + "\"lines\":[{\"sku\":\"A\",\"quantity\":1,\"unitPrice\":10}]}";
        mvc.perform(post("/api/orders").header("Idempotency-Key", "key-1")
                        .contentType(MediaType.APPLICATION_JSON).content(body.formatted("c2")))
                .andExpect(status().isConflict());
        mvc.perform(post("/api/orders").header("Idempotency-Key", "key-1")
                        .contentType(MediaType.APPLICATION_JSON).content(body.formatted("c1")))
                .andExpect(status().isOk());
    }

    private static final String ORDER = "{\"customerId\":\"c1\",\"currency\":\"USD\","
            + "\"lines\":[{\"sku\":\"A\",\"quantity\":1,\"unitPrice\":10}]}";

    @Test
    @DisplayName("losing a race for the same key returns the order the other request saved")
    void sameKeyRaceReturnsSavedOrder() throws Exception {
        when(orders.findById("key-1")).thenReturn(Optional.empty(), Optional.of(
                Order.create("key-1", "c1", List.of(), BigDecimal.TEN, "USD")));
        when(saga.startSaga(any(), any(), any(), any()))
                .thenThrow(new DataIntegrityViolationException("duplicate key"));

        mvc.perform(post("/api/orders").header("Idempotency-Key", "key-1")
                        .contentType(MediaType.APPLICATION_JSON).content(ORDER))
                .andExpect(status().isOk());
    }

    @Test
    @DisplayName("a key longer than the id column is refused instead of failing in the database")
    void rejectsLongKey() throws Exception {
        mvc.perform(post("/api/orders").header("Idempotency-Key", "k".repeat(65))
                        .contentType(MediaType.APPLICATION_JSON).content(ORDER))
                .andExpect(status().isBadRequest());

        verify(saga, never()).startSaga(any(), any(), any(), any());
    }
}
