package dev.commerce.inventory.service;

import dev.commerce.inventory.domain.Product;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Immutable read model of one SKU's stock. This is what the stock-lookup cache stores (as JSON in
 * Redis), so cached reads never hand out a live JPA entity.
 */
public record ProductSnapshot(String sku, String name, BigDecimal price, int availableQuantity,
                              int reservedQuantity, Instant updatedAt) {

    public static ProductSnapshot of(Product p) {
        return new ProductSnapshot(p.getSku(), p.getName(), p.getPrice(), p.getAvailableQuantity(),
                p.getReservedQuantity(), p.getUpdatedAt());
    }
}
