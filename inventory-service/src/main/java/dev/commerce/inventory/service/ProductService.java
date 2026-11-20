package dev.commerce.inventory.service;

import dev.commerce.inventory.cache.CacheConfig;
import dev.commerce.inventory.cache.ProductCacheInvalidator;
import dev.commerce.inventory.domain.Product;
import dev.commerce.inventory.domain.ProductRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.util.List;

@Service
public class ProductService {

    private static final Logger log = LoggerFactory.getLogger(ProductService.class);

    private final ProductRepository products;
    private final ProductCacheInvalidator cacheInvalidator;

    public ProductService(ProductRepository products, ProductCacheInvalidator cacheInvalidator) {
        this.products = products;
        this.cacheInvalidator = cacheInvalidator;
    }

    /** Catalog listing: always read from Postgres (see {@link CacheConfig} for why it isn't cached). */
    @Transactional(readOnly = true)
    public List<ProductSnapshot> list() {
        return products.findAllByOrderBySku().stream().map(ProductSnapshot::of).toList();
    }

    /**
     * Stock lookup for one SKU: the hot read path, served from Redis when cached. The method body
     * runs only on a cache miss. Unknown SKUs throw and are not cached.
     */
    @Cacheable(cacheNames = CacheConfig.PRODUCTS, key = "#sku")
    @Transactional(readOnly = true)
    public ProductSnapshot get(String sku) {
        log.debug("products cache miss for {}: loading from Postgres", sku);
        return ProductSnapshot.of(load(sku));
    }

    @Transactional
    public ProductSnapshot upsert(String sku, String name, BigDecimal price, int availableQuantity) {
        Product product = products.findById(sku)
                .map(p -> {
                    p.update(name, price, availableQuantity);
                    return p;
                })
                .orElseGet(() -> new Product(sku, name, price, availableQuantity));
        Product saved = products.save(product);
        cacheInvalidator.evictAfterCommit(List.of(sku));
        return ProductSnapshot.of(saved);
    }

    @Transactional
    public ProductSnapshot restock(String sku, int quantity) {
        Product product = load(sku);
        product.restock(quantity);
        cacheInvalidator.evictAfterCommit(List.of(sku));
        return ProductSnapshot.of(product);
    }

    private Product load(String sku) {
        return products.findById(sku).orElseThrow(() -> new NotFoundException("Product " + sku + " not found"));
    }
}
