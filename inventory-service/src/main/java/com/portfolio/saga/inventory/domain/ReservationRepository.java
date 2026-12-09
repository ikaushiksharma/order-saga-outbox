package com.portfolio.saga.inventory.domain;

import java.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;

public interface ReservationRepository extends JpaRepository<Reservation, String> {

    Optional<Reservation> findByOrderId(String orderId);

    boolean existsByOrderId(String orderId);
}
