package dev.commerce.inventory.domain;

import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.Collection;
import java.util.List;

public interface ProductRepository extends JpaRepository<Product, String> {

    /**
     * SELECT ... FOR UPDATE on every SKU in the order. Rows are always locked in SKU order so two
     * concurrent reservations touching overlapping SKUs cannot deadlock.
     */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select p from Product p where p.sku in :skus order by p.sku")
    List<Product> lockAllBySku(@Param("skus") Collection<String> skus);

    List<Product> findAllByOrderBySku();
}
