package dev.commerce.inventory.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Stock for one SKU. {@code availableQuantity} is what can still be sold; {@code reservedQuantity}
 * is held by in-flight orders. Reserve moves units available -> reserved; release moves them back;
 * commit removes them from reserved (they have shipped / been sold).
 */
@Entity
@Table(name = "products")
public class Product {

    @Id
    @Column(length = 64)
    private String sku;

    @Column(nullable = false)
    private String name;

    @Column(nullable = false, precision = 12, scale = 2)
    private BigDecimal price;

    @Column(name = "available_quantity", nullable = false)
    private int availableQuantity;

    @Column(name = "reserved_quantity", nullable = false)
    private int reservedQuantity;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    @Version
    private long version;

    protected Product() {
    }

    public Product(String sku, String name, BigDecimal price, int availableQuantity) {
        this.sku = sku;
        update(name, price, availableQuantity);
    }

    public void update(String name, BigDecimal price, int availableQuantity) {
        if (availableQuantity < 0) {
            throw new IllegalArgumentException("availableQuantity must be >= 0");
        }
        this.name = name;
        this.price = price;
        this.availableQuantity = availableQuantity;
        touch();
    }

    public void restock(int quantity) {
        if (quantity <= 0) {
            throw new IllegalArgumentException("restock quantity must be > 0");
        }
        availableQuantity += quantity;
        touch();
    }

    public boolean canReserve(int quantity) {
        return availableQuantity >= quantity;
    }

    public void reserve(int quantity) {
        if (!canReserve(quantity)) {
            throw new IllegalStateException("Insufficient stock for " + sku);
        }
        availableQuantity -= quantity;
        reservedQuantity += quantity;
        touch();
    }

    public void release(int quantity) {
        int released = Math.min(quantity, reservedQuantity);
        reservedQuantity -= released;
        availableQuantity += released;
        touch();
    }

    public void commit(int quantity) {
        reservedQuantity -= Math.min(quantity, reservedQuantity);
        touch();
    }

    private void touch() {
        updatedAt = Instant.now();
    }

    public String getSku() {
        return sku;
    }

    public String getName() {
        return name;
    }

    public BigDecimal getPrice() {
        return price;
    }

    public int getAvailableQuantity() {
        return availableQuantity;
    }

    public int getReservedQuantity() {
        return reservedQuantity;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }
}
