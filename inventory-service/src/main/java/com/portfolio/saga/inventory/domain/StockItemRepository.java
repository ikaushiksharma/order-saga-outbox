package com.portfolio.saga.inventory.domain;

import jakarta.persistence.LockModeType;
import java.util.List;
import java.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface StockItemRepository extends JpaRepository<StockItem, String> {

    /**
     * Locks the stock rows for update.
     *
     * <p>{@code PESSIMISTIC_WRITE} emits {@code SELECT ... FOR UPDATE}, serialising concurrent
     * reservations for the same SKU. Optimistic locking alone would be wrong here: it detects the
     * conflict only at flush time and throws, so under contention for a scarce SKU most requests
     * would fail with a version conflict rather than being correctly queued and served in turn.
     *
     * <p>SKUs are locked in a caller-sorted order to prevent deadlock — see
     * {@code InventoryService#reserve}.
     */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select s from StockItem s where s.sku = :sku")
    Optional<StockItem> findBySkuForUpdate(@Param("sku") String sku);

    List<StockItem> findBySkuIn(List<String> skus);
}
