package dev.commerce.notification.domain;

import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.UUID;

public interface NotificationRepository extends JpaRepository<Notification, Long> {

    List<Notification> findByOrderIdOrderByCreatedAt(UUID orderId);

    List<Notification> findAllByOrderByCreatedAtDesc(Pageable pageable);
}
