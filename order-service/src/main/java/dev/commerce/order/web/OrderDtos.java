package dev.commerce.order.web;

import dev.commerce.order.domain.Order;
import dev.commerce.order.domain.OrderStatus;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Email;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.Size;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

public final class OrderDtos {

    public record CreateOrderRequest(
            @Schema(example = "jane@example.com") @NotBlank @Email String customerEmail,
            @NotEmpty @Size(max = 50) List<@Valid ItemRequest> items) {
    }

    public record ItemRequest(
            @Schema(example = "SKU-001") @NotBlank @Size(max = 64) String sku,
            @Schema(example = "2") @Min(1) @Max(1000) int quantity) {
    }

    public record OrderResponse(
            UUID id,
            String customerEmail,
            OrderStatus status,
            BigDecimal totalAmount,
            String failureReason,
            List<ItemResponse> items,
            Instant createdAt,
            Instant updatedAt) {

        static OrderResponse from(Order order) {
            return new OrderResponse(
                    order.getId(),
                    order.getCustomerEmail(),
                    order.getStatus(),
                    order.getTotalAmount(),
                    order.getFailureReason(),
                    order.getItems().stream()
                            .map(i -> new ItemResponse(i.getSku(), i.getQuantity(), i.getUnitPrice()))
                            .toList(),
                    order.getCreatedAt(),
                    order.getUpdatedAt());
        }
    }

    public record ItemResponse(String sku, int quantity, BigDecimal unitPrice) {
    }

    private OrderDtos() {
    }
}
