package dev.commerce.order.web;

import dev.commerce.order.domain.Order;
import dev.commerce.order.domain.OrderStatus;
import dev.commerce.order.metrics.OrderMetrics;
import dev.commerce.order.service.OrderService;
import dev.commerce.order.web.OrderDtos.CreateOrderRequest;
import dev.commerce.order.web.OrderDtos.ItemRequest;
import dev.commerce.order.web.OrderDtos.OrderResponse;
import io.micrometer.core.instrument.Timer;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.net.URI;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api/orders")
@Tag(name = "Orders")
public class OrderController {

    private final OrderService orderService;
    private final OrderMetrics metrics;

    public OrderController(OrderService orderService, OrderMetrics metrics) {
        this.orderService = orderService;
        this.metrics = metrics;
    }

    @PostMapping
    @Operation(summary = "Place an order",
            description = "Returns 202 Accepted with the order in CREATED. Poll GET /api/orders/{id} to watch the saga progress.")
    public ResponseEntity<OrderResponse> create(@Valid @RequestBody CreateOrderRequest request) {
        Map<String, Integer> quantities = new LinkedHashMap<>();
        for (ItemRequest item : request.items()) {
            quantities.merge(item.sku().trim(), item.quantity(), Integer::sum);
        }
        // Timed around the service call so the measurement includes the commit and the hand-off of
        // OrderCreated to the producer, which run after the transactional method body returns.
        Timer.Sample sample = metrics.startCreation();
        String outcome = "error";
        try {
            Order order = orderService.createOrder(request.customerEmail(), quantities);
            outcome = "success";
            return ResponseEntity.accepted()
                    .location(URI.create("/api/orders/" + order.getId()))
                    .body(OrderResponse.from(order));
        } finally {
            metrics.stopCreation(sample, outcome);
        }
    }

    @GetMapping("/{id}")
    @Operation(summary = "Get an order by id")
    public OrderResponse get(@PathVariable UUID id) {
        return OrderResponse.from(orderService.getOrder(id));
    }

    @GetMapping
    @Operation(summary = "List recent orders, optionally filtered by status")
    public List<OrderResponse> list(@RequestParam(required = false) OrderStatus status,
                                    @RequestParam(defaultValue = "20") int limit) {
        return orderService.listOrders(status, limit).stream().map(OrderResponse::from).toList();
    }
}
