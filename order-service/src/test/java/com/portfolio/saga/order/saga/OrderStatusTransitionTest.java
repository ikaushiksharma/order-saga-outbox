package com.portfolio.saga.order.saga;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.portfolio.saga.order.domain.IllegalOrderTransitionException;
import com.portfolio.saga.order.domain.Order;
import com.portfolio.saga.order.domain.OrderStatus;
import java.math.BigDecimal;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Pure unit tests of the saga state machine — no Spring, no database, no Kafka.
 *
 * <p>The state machine is the part most likely to be wrong and the cheapest to test in isolation.
 * Pushing these assertions down to a plain unit test keeps the expensive integration tests focused
 * on integration concerns.
 */
class OrderStatusTransitionTest {

    private static Order newOrder() {
        return Order.create("o1", "c1",
                List.of(new Order.Line("SKU-1", 1, new BigDecimal("10.00"))),
                new BigDecimal("10.00"), "USD");
    }

    @Test
    @DisplayName("a new order starts PENDING")
    void startsPending() {
        assertThat(newOrder().getStatus()).isEqualTo(OrderStatus.PENDING);
    }

    @Test
    @DisplayName("happy path: PENDING → INVENTORY_RESERVED → CONFIRMED")
    void happyPath() {
        var order = newOrder();
        order.markInventoryReserved("res-1");
        assertThat(order.getStatus()).isEqualTo(OrderStatus.INVENTORY_RESERVED);

        order.markConfirmed("pay-1");
        assertThat(order.getStatus()).isEqualTo(OrderStatus.CONFIRMED);
        assertThat(order.getPaymentId()).isEqualTo("pay-1");
        assertThat(order.getReservationId()).isEqualTo("res-1");
    }

    @Test
    @DisplayName("early failure: PENDING → CANCELLED with no compensation needed")
    void inventoryFailureCancelsDirectly() {
        var order = newOrder();
        order.markCancelled("out of stock");

        assertThat(order.getStatus()).isEqualTo(OrderStatus.CANCELLED);
        assertThat(order.getFailureReason()).isEqualTo("out of stock");
    }

    @Test
    @DisplayName("late failure must pass through COMPENSATING, never straight to CANCELLED")
    void paymentFailureMustCompensateFirst() {
        var order = newOrder();
        order.markInventoryReserved("res-1");

        // THE bug this state machine prevents: cancelling directly would mark the order finished
        // while stock stayed reserved forever.
        assertThatThrownBy(() -> order.markCancelled("payment declined"))
                .isInstanceOf(IllegalOrderTransitionException.class)
                .hasMessageContaining("INVENTORY_RESERVED")
                .hasMessageContaining("CANCELLED");

        order.beginCompensation("payment declined");
        assertThat(order.getStatus()).isEqualTo(OrderStatus.COMPENSATING);

        order.markCancelled("payment declined");
        assertThat(order.getStatus()).isEqualTo(OrderStatus.CANCELLED);
    }

    @Test
    @DisplayName("cannot confirm an order whose inventory was never reserved")
    void cannotConfirmWithoutReservation() {
        assertThatThrownBy(() -> newOrder().markConfirmed("pay-1"))
                .isInstanceOf(IllegalOrderTransitionException.class);
    }

    @ParameterizedTest
    @EnumSource(value = OrderStatus.class, names = {"CONFIRMED", "CANCELLED"})
    @DisplayName("terminal states accept no further transitions")
    void terminalStatesAreFinal(OrderStatus terminal) {
        assertThat(terminal.isTerminal()).isTrue();
        for (OrderStatus target : OrderStatus.values()) {
            assertThat(terminal.canTransitionTo(target))
                    .as("%s must not transition to %s", terminal, target)
                    .isFalse();
        }
    }

    @Test
    @DisplayName("compensation can only end in cancellation")
    void compensatingOnlyLeadsToCancelled() {
        assertThat(OrderStatus.COMPENSATING.canTransitionTo(OrderStatus.CANCELLED)).isTrue();
        assertThat(OrderStatus.COMPENSATING.canTransitionTo(OrderStatus.CONFIRMED))
                .as("a compensating saga must never succeed")
                .isFalse();
    }

    @Test
    @DisplayName("isAlreadyAtLeast lets handlers ignore duplicate or late events safely")
    void duplicateGuard() {
        var order = newOrder();
        order.markInventoryReserved("res-1");

        assertThat(order.isAlreadyAtLeast(OrderStatus.INVENTORY_RESERVED))
                .as("a redelivered InventoryReserved must be a no-op, not an exception")
                .isTrue();

        order.markConfirmed("pay-1");
        assertThat(order.isAlreadyAtLeast(OrderStatus.INVENTORY_RESERVED))
                .as("terminal orders ignore everything")
                .isTrue();
    }

    @Test
    @DisplayName("aggregate internals are not exposed for mutation")
    void linesAreDefensivelyCopied() {
        var order = newOrder();
        var lines = order.getLines();

        assertThatThrownBy(() -> lines.add(new Order.Line("SKU-2", 1, BigDecimal.ONE)))
                .isInstanceOf(UnsupportedOperationException.class);
    }
}
