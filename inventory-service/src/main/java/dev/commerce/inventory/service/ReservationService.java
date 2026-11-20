package dev.commerce.inventory.service;

import dev.commerce.common.messaging.EventPublisher;
import dev.commerce.events.OrderConfirmed;
import dev.commerce.events.OrderCreated;
import dev.commerce.events.StockReleaseRequested;
import dev.commerce.events.StockReservationFailed;
import dev.commerce.events.StockReserved;
import dev.commerce.events.Topics;
import dev.commerce.inventory.cache.ProductCacheInvalidator;
import dev.commerce.inventory.domain.Product;
import dev.commerce.inventory.domain.ProductRepository;
import dev.commerce.inventory.domain.Reservation;
import dev.commerce.inventory.domain.ReservationItem;
import dev.commerce.inventory.domain.ReservationRepository;
import dev.commerce.inventory.domain.ReservationStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;

@Service
public class ReservationService {

    private static final Logger log = LoggerFactory.getLogger(ReservationService.class);

    private final ProductRepository products;
    private final ReservationRepository reservations;
    private final EventPublisher events;
    private final ProductCacheInvalidator productCache;

    public ReservationService(ProductRepository products, ReservationRepository reservations, EventPublisher events,
                              ProductCacheInvalidator productCache) {
        this.products = products;
        this.reservations = reservations;
        this.events = events;
        this.productCache = productCache;
    }

    /**
     * All-or-nothing reservation. Inside ONE transaction we lock every product row, verify every
     * line, decrement stock and insert the reservation + items. Either all of that commits together
     * (and StockReserved is published after commit) or none of it does.
     */
    @Transactional
    public void reserve(OrderCreated event) {
        if (reservations.existsByOrderId(event.orderId())) {
            log.info("Reservation for order {} already exists, skipping", event.orderId());
            return;
        }

        Map<String, Integer> requested = new TreeMap<>();
        event.items().forEach(line -> requested.merge(line.sku(), line.quantity(), Integer::sum));

        Map<String, Product> locked = products.lockAllBySku(requested.keySet()).stream()
                .collect(Collectors.toMap(Product::getSku, Function.identity()));

        List<String> problems = new ArrayList<>();
        requested.forEach((sku, qty) -> {
            Product p = locked.get(sku);
            if (p == null) {
                problems.add("unknown SKU " + sku);
            } else if (!p.canReserve(qty)) {
                problems.add("insufficient stock for %s (requested %d, available %d)".formatted(sku, qty, p.getAvailableQuantity()));
            }
        });

        if (!problems.isEmpty()) {
            String reason = String.join("; ", problems);
            events.publish(Topics.STOCK_RESERVATION_FAILED, StockReservationFailed.of(event.orderId(), reason));
            log.info("Reservation for order {} rejected: {}", event.orderId(), reason);
            return;
        }

        Reservation reservation = new Reservation(event.orderId());
        requested.forEach((sku, qty) -> {
            Product p = locked.get(sku);
            p.reserve(qty);
            reservation.addItem(sku, qty, p.getPrice());
        });
        reservations.save(reservation);
        // Stock of these SKUs changed: drop their cached lookups once this transaction commits.
        productCache.evictAfterCommit(requested.keySet());

        List<StockReserved.PricedLine> lines = reservation.getItems().stream()
                .map(i -> new StockReserved.PricedLine(i.getSku(), i.getQuantity(), i.getUnitPrice()))
                .toList();
        events.publish(Topics.STOCK_RESERVED,
                StockReserved.of(event.orderId(), reservation.getId(), lines, reservation.total()));
        log.info("Reserved stock for order {} ({} line(s), total {})", event.orderId(), lines.size(), reservation.total());
    }

    /** Saga compensation: return held units to available stock. */
    @Transactional
    public void release(StockReleaseRequested event) {
        reservations.findByOrderId(event.orderId()).ifPresentOrElse(reservation -> {
            if (reservation.getStatus() != ReservationStatus.RESERVED) {
                log.info("Reservation for order {} is {}, nothing to release", event.orderId(), reservation.getStatus());
                return;
            }
            Map<String, Product> locked = lockProductsOf(reservation);
            reservation.getItems().forEach(i -> locked.get(i.getSku()).release(i.getQuantity()));
            reservation.markReleased();
            productCache.evictAfterCommit(locked.keySet());
            log.info("Released reservation for order {} ({})", event.orderId(), event.reason());
        }, () -> log.warn("No reservation found for order {} to release", event.orderId()));
    }

    /** Order confirmed: held units are now sold. */
    @Transactional
    public void commit(OrderConfirmed event) {
        reservations.findByOrderId(event.orderId()).ifPresentOrElse(reservation -> {
            if (reservation.getStatus() != ReservationStatus.RESERVED) {
                log.info("Reservation for order {} is {}, nothing to commit", event.orderId(), reservation.getStatus());
                return;
            }
            Map<String, Product> locked = lockProductsOf(reservation);
            reservation.getItems().forEach(i -> locked.get(i.getSku()).commit(i.getQuantity()));
            reservation.markCommitted();
            productCache.evictAfterCommit(locked.keySet());
            log.info("Committed reservation for order {}", event.orderId());
        }, () -> log.warn("No reservation found for order {} to commit", event.orderId()));
    }

    @Transactional(readOnly = true)
    public Reservation getByOrderId(UUID orderId) {
        return reservations.findByOrderId(orderId)
                .orElseThrow(() -> new NotFoundException("No reservation for order " + orderId));
    }

    private Map<String, Product> lockProductsOf(Reservation reservation) {
        List<String> skus = reservation.getItems().stream().map(ReservationItem::getSku).toList();
        return products.lockAllBySku(skus).stream()
                .collect(Collectors.toMap(Product::getSku, Function.identity()));
    }
}
