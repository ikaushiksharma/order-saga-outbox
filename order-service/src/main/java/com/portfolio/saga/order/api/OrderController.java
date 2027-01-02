package com.portfolio.saga.order.api;

import com.portfolio.saga.order.domain.Order;
import com.portfolio.saga.order.domain.OrderRepository;
import com.portfolio.saga.order.saga.OrderSagaOrchestrator;
import jakarta.validation.Valid;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/orders")
public class OrderController {

    private final OrderSagaOrchestrator saga;
    private final OrderRepository orders;

    public OrderController(OrderSagaOrchestrator saga, OrderRepository orders) {
        this.saga = saga;
        this.orders = orders;
    }

    /**
     * Creates an order and starts the saga.
     *
     * <p>{@code Idempotency-Key} is accepted so a client that retries after a network timeout does
     * not create a second order. The key becomes the order id, so a retry hits the existing row and
     * returns {@code 200} instead of creating a duplicate. Without this, "did my order go through?"
     * is unanswerable by the client and duplicate orders are inevitable.
     */
    @PostMapping
    public ResponseEntity<OrderResponse> create(
            @RequestHeader(value = "Idempotency-Key", required = false) @Size(max = 64) String idempotencyKey,
            @Valid @RequestBody CreateOrderRequest request) {

        String orderId = idempotencyKey != null && !idempotencyKey.isBlank()
                ? idempotencyKey.trim()
                : UUID.randomUUID().toString();

        var existing = orders.findById(orderId);
        if (existing.isPresent()) {
            return replay(existing.get(), request.customerId());
        }

        var lines = request.lines().stream()
                .map(l -> new Order.Line(l.sku(), l.quantity(), l.unitPrice()))
                .toList();

        try {
            var order = saga.startSaga(orderId, request.customerId(), lines, request.currency());
            return ResponseEntity.status(HttpStatus.ACCEPTED).body(OrderResponse.from(order));
        } catch (DataIntegrityViolationException e) {
            // Two requests with the same key passed the check above together, and the other one
            // saved first. Anything else that broke a constraint is still an error.
            return replay(orders.findById(orderId).orElseThrow(() -> e), request.customerId());
        }
    }

    /**
     * Answers a repeated key with the stored order. The key is chosen by the client, so two
     * customers can pick the same one, and replaying the order to the other one would leak it.
     */
    private static ResponseEntity<OrderResponse> replay(Order order, String customerId) {
        if (!order.getCustomerId().equals(customerId)) {
            return ResponseEntity.status(HttpStatus.CONFLICT).build();
        }
        return ResponseEntity.ok(OrderResponse.from(order));
    }

    @GetMapping("/{id}")
    public ResponseEntity<OrderResponse> get(@PathVariable String id) {
        return orders.findById(id)
                .map(OrderResponse::from)
                .map(ResponseEntity::ok)
                .orElseGet(() -> ResponseEntity.notFound().build());
    }

    @GetMapping
    public List<OrderResponse> byCustomer(@RequestHeader("X-Customer-Id") String customerId) {
        return orders.findByCustomerIdOrderByCreatedAtDesc(customerId).stream()
                .map(OrderResponse::from)
                .toList();
    }

    public record CreateOrderRequest(
            @NotBlank String customerId,
            @NotEmpty @Valid List<LineRequest> lines,
            @NotBlank @Size(min = 3, max = 3) String currency) {

        public record LineRequest(
                @NotBlank String sku,
                @Min(1) int quantity,
                @NotNull @DecimalMin(value = "0.00", inclusive = false) BigDecimal unitPrice) {
        }
    }

    public record OrderResponse(
            String id,
            String customerId,
            String status,
            BigDecimal totalAmount,
            String currency,
            String reservationId,
            String paymentId,
            String failureReason) {

        static OrderResponse from(Order order) {
            return new OrderResponse(
                    order.getId(),
                    order.getCustomerId(),
                    order.getStatus().name(),
                    order.getTotalAmount(),
                    order.getCurrency(),
                    order.getReservationId(),
                    order.getPaymentId(),
                    order.getFailureReason());
        }
    }
}
