package com.portfolio.saga.inventory.api;

import com.portfolio.saga.inventory.domain.StockItem;
import com.portfolio.saga.inventory.domain.StockItemRepository;
import com.portfolio.saga.inventory.service.InventoryService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import java.util.List;
import java.util.Map;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Stock administration, and the read model used by tests and demos to observe compensation. */
@RestController
@RequestMapping("/api/stock")
public class StockController {

    private final StockItemRepository stock;
    private final InventoryService inventory;

    public StockController(StockItemRepository stock, InventoryService inventory) {
        this.stock = stock;
        this.inventory = inventory;
    }

    @GetMapping
    public List<Map<String, Object>> all() {
        return stock.findAll().stream()
                .map(s -> Map.<String, Object>of(
                        "sku", s.getSku(),
                        "available", s.getAvailable(),
                        "reserved", s.getReserved()))
                .toList();
    }

    @GetMapping("/{sku}")
    public ResponseEntity<Map<String, Object>> one(@PathVariable String sku) {
        return stock.findById(sku)
                .map(s -> ResponseEntity.ok(Map.<String, Object>of(
                        "sku", s.getSku(),
                        "available", s.getAvailable(),
                        "reserved", s.getReserved())))
                .orElseGet(() -> ResponseEntity.notFound().build());
    }

    @PostMapping
    public StockItem upsert(@Valid @RequestBody StockRequest request) {
        return inventory.upsertStock(request.sku(), request.quantity());
    }

    public record StockRequest(@NotBlank String sku, @Min(0) int quantity) {
    }
}
