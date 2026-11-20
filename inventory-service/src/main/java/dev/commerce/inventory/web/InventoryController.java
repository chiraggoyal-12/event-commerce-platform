package dev.commerce.inventory.web;

import dev.commerce.inventory.domain.Reservation;
import dev.commerce.inventory.domain.ReservationStatus;
import dev.commerce.inventory.service.ProductService;
import dev.commerce.inventory.service.ProductSnapshot;
import dev.commerce.inventory.service.ReservationService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api")
@Tag(name = "Inventory")
public class InventoryController {

    private final ProductService productService;
    private final ReservationService reservationService;

    public InventoryController(ProductService productService, ReservationService reservationService) {
        this.productService = productService;
        this.reservationService = reservationService;
    }

    public record ProductResponse(String sku, String name, BigDecimal price, int availableQuantity,
                                  int reservedQuantity, Instant updatedAt) {
        static ProductResponse from(ProductSnapshot p) {
            return new ProductResponse(p.sku(), p.name(), p.price(), p.availableQuantity(),
                    p.reservedQuantity(), p.updatedAt());
        }
    }

    public record UpsertProductRequest(@NotBlank String name,
                                       @NotNull @DecimalMin("0.00") BigDecimal price,
                                       @Min(0) int availableQuantity) {
    }

    public record RestockRequest(@Min(1) int quantity) {
    }

    public record ReservationResponse(UUID id, UUID orderId, ReservationStatus status,
                                      List<Line> items, Instant createdAt, Instant updatedAt) {
        public record Line(String sku, int quantity, BigDecimal unitPrice) {
        }

        static ReservationResponse from(Reservation r) {
            return new ReservationResponse(r.getId(), r.getOrderId(), r.getStatus(),
                    r.getItems().stream().map(i -> new Line(i.getSku(), i.getQuantity(), i.getUnitPrice())).toList(),
                    r.getCreatedAt(), r.getUpdatedAt());
        }
    }

    @GetMapping("/products")
    @Operation(summary = "List all products with stock levels")
    public List<ProductResponse> products() {
        return productService.list().stream().map(ProductResponse::from).toList();
    }

    @GetMapping("/products/{sku}")
    @Operation(summary = "Get one product's stock level",
            description = "Served from the Redis stock-lookup cache when present (TTL 60s, evicted on every stock change).")
    public ProductResponse product(@PathVariable String sku) {
        return ProductResponse.from(productService.get(sku));
    }

    @PutMapping("/products/{sku}")
    @Operation(summary = "Create or replace a product")
    public ProductResponse upsert(@PathVariable String sku, @Valid @RequestBody UpsertProductRequest request) {
        return ProductResponse.from(productService.upsert(sku, request.name(), request.price(), request.availableQuantity()));
    }

    @PostMapping("/products/{sku}/restock")
    @Operation(summary = "Add units to available stock")
    public ProductResponse restock(@PathVariable String sku, @Valid @RequestBody RestockRequest request) {
        return ProductResponse.from(productService.restock(sku, request.quantity()));
    }

    @GetMapping("/reservations/{orderId}")
    @Operation(summary = "Get the stock reservation held for an order")
    public ReservationResponse reservation(@PathVariable UUID orderId) {
        return ReservationResponse.from(reservationService.getByOrderId(orderId));
    }
}
