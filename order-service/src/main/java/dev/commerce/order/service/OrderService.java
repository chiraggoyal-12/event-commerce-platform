package dev.commerce.order.service;

import dev.commerce.common.messaging.EventPublisher;
import dev.commerce.events.OrderCreated;
import dev.commerce.events.Topics;
import dev.commerce.order.domain.Order;
import dev.commerce.order.domain.OrderRepository;
import dev.commerce.order.domain.OrderStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Map;
import java.util.UUID;

@Service
public class OrderService {

    private static final Logger log = LoggerFactory.getLogger(OrderService.class);

    private final OrderRepository orders;
    private final EventPublisher events;

    public OrderService(OrderRepository orders, EventPublisher events) {
        this.orders = orders;
        this.events = events;
    }

    /**
     * Persists the order in CREATED and emits OrderCreated in the same unit of work. The HTTP caller
     * gets 202 Accepted immediately; the rest of the saga runs asynchronously over Kafka.
     */
    @Transactional
    public Order createOrder(String customerEmail, Map<String, Integer> quantitiesBySku) {
        Order order = orders.save(Order.create(customerEmail, quantitiesBySku));
        List<OrderCreated.Line> lines = order.getItems().stream()
                .map(i -> new OrderCreated.Line(i.getSku(), i.getQuantity()))
                .toList();
        events.publish(Topics.ORDER_CREATED, OrderCreated.of(order.getId(), customerEmail, lines));
        log.info("Order {} created for {} with {} line(s)", order.getId(), customerEmail, lines.size());
        return order;
    }

    @Transactional(readOnly = true)
    public Order getOrder(UUID orderId) {
        return orders.findById(orderId).orElseThrow(() -> new OrderNotFoundException(orderId));
    }

    @Transactional(readOnly = true)
    public List<Order> listOrders(OrderStatus status, int limit) {
        PageRequest page = PageRequest.ofSize(Math.min(Math.max(limit, 1), 200));
        return status == null
                ? orders.findAllByOrderByCreatedAtDesc(page)
                : orders.findByStatusOrderByCreatedAtDesc(status, page);
    }
}
