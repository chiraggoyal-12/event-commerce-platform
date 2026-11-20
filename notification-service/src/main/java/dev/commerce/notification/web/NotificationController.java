package dev.commerce.notification.web;

import dev.commerce.notification.domain.Notification;
import dev.commerce.notification.service.NotificationService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/notifications")
@Tag(name = "Notifications")
public class NotificationController {

    private final NotificationService notificationService;

    public NotificationController(NotificationService notificationService) {
        this.notificationService = notificationService;
    }

    public record NotificationResponse(Long id, UUID orderId, String eventType, String channel,
                                       String recipient, String subject, String body, Instant createdAt) {
        static NotificationResponse from(Notification n) {
            return new NotificationResponse(n.getId(), n.getOrderId(), n.getEventType(), n.getChannel(),
                    n.getRecipient(), n.getSubject(), n.getBody(), n.getCreatedAt());
        }
    }

    @GetMapping
    @Operation(summary = "List notifications for an order, or the most recent ones")
    public List<NotificationResponse> list(@RequestParam(required = false) UUID orderId,
                                           @RequestParam(defaultValue = "20") int limit) {
        return notificationService.find(orderId, limit).stream().map(NotificationResponse::from).toList();
    }
}
