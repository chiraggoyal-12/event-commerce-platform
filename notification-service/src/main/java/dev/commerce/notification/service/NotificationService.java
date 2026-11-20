package dev.commerce.notification.service;

import dev.commerce.events.OrderCancelled;
import dev.commerce.events.OrderConfirmed;
import dev.commerce.notification.domain.Notification;
import dev.commerce.notification.domain.NotificationRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.UUID;

/** "Sends" email by logging it and persisting a notification record (no real SMTP in the demo). */
@Service
public class NotificationService {

    private static final Logger log = LoggerFactory.getLogger(NotificationService.class);

    private final NotificationRepository notifications;

    public NotificationService(NotificationRepository notifications) {
        this.notifications = notifications;
    }

    @Transactional
    public void onOrderConfirmed(OrderConfirmed event) {
        send(new Notification(event.orderId(), "OrderConfirmed", event.customerEmail(),
                "Your order is confirmed",
                "Good news! Order %s has been confirmed. Total charged: %s.".formatted(event.orderId(), event.totalAmount())));
    }

    @Transactional
    public void onOrderCancelled(OrderCancelled event) {
        send(new Notification(event.orderId(), "OrderCancelled", event.customerEmail(),
                "Your order was cancelled",
                "Sorry, order %s was cancelled. Reason: %s".formatted(event.orderId(), event.reason())));
    }

    @Transactional(readOnly = true)
    public List<Notification> find(UUID orderId, int limit) {
        return orderId != null
                ? notifications.findByOrderIdOrderByCreatedAt(orderId)
                : notifications.findAllByOrderByCreatedAtDesc(PageRequest.ofSize(Math.min(Math.max(limit, 1), 200)));
    }

    private void send(Notification n) {
        notifications.save(n);
        log.info("[EMAIL] to={} subject=\"{}\" body=\"{}\"", n.getRecipient(), n.getSubject(), n.getBody());
    }
}
