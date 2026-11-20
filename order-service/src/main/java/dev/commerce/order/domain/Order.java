package dev.commerce.order.domain;

import jakarta.persistence.CascadeType;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.FetchType;
import jakarta.persistence.Id;
import jakarta.persistence.OneToMany;
import jakarta.persistence.OrderBy;
import jakarta.persistence.Table;
import jakarta.persistence.Version;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Order aggregate. All state changes go through {@link #transitionTo}, which enforces the
 * {@link OrderStatus} state machine; {@code @Version} guards against lost updates if two events
 * for the same order were ever processed concurrently.
 */
@Entity
@Table(name = "orders")
public class Order {

    @Id
    private UUID id;

    @Column(name = "customer_email", nullable = false)
    private String customerEmail;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 32)
    private OrderStatus status;

    @Column(name = "total_amount", precision = 12, scale = 2)
    private BigDecimal totalAmount;

    @Column(name = "failure_reason", length = 500)
    private String failureReason;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    @Version
    private long version;

    @OneToMany(mappedBy = "order", cascade = CascadeType.ALL, orphanRemoval = true, fetch = FetchType.EAGER)
    @OrderBy("id")
    private List<OrderItem> items = new ArrayList<>();

    protected Order() {
    }

    public static Order create(String customerEmail, Map<String, Integer> quantitiesBySku) {
        if (quantitiesBySku.isEmpty()) {
            throw new IllegalArgumentException("order must contain at least one item");
        }
        Order order = new Order();
        order.id = UUID.randomUUID();
        order.customerEmail = customerEmail;
        order.status = OrderStatus.CREATED;
        order.createdAt = Instant.now();
        order.updatedAt = order.createdAt;
        quantitiesBySku.forEach((sku, qty) -> order.items.add(new OrderItem(order, sku, qty)));
        return order;
    }

    /** CREATED -> PAYMENT_PENDING, recording the prices inventory assigned. */
    public void markPaymentPending(Map<String, BigDecimal> unitPriceBySku, BigDecimal total) {
        transitionTo(OrderStatus.PAYMENT_PENDING);
        items.forEach(item -> item.price(unitPriceBySku.get(item.getSku())));
        this.totalAmount = total;
    }

    public void confirm() {
        transitionTo(OrderStatus.CONFIRMED);
    }

    public void cancel(String reason) {
        transitionTo(OrderStatus.CANCELLED);
        this.failureReason = reason;
    }

    private void transitionTo(OrderStatus next) {
        if (!status.canTransitionTo(next)) {
            throw new InvalidOrderStateTransitionException(id, status, next);
        }
        this.status = next;
        this.updatedAt = Instant.now();
    }

    public UUID getId() {
        return id;
    }

    public String getCustomerEmail() {
        return customerEmail;
    }

    public OrderStatus getStatus() {
        return status;
    }

    public BigDecimal getTotalAmount() {
        return totalAmount;
    }

    public String getFailureReason() {
        return failureReason;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }

    public List<OrderItem> getItems() {
        return Collections.unmodifiableList(items);
    }
}
