package dev.commerce.payment.web;

import dev.commerce.payment.domain.Payment;
import dev.commerce.payment.domain.PaymentStatus;
import dev.commerce.payment.service.PaymentService;
import dev.commerce.payment.simulation.PaymentGatewaySimulator;
import dev.commerce.payment.simulation.SimulationMode;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@RestController
@RequestMapping("/api/payments")
@Tag(name = "Payments")
public class PaymentController {

    private final PaymentService paymentService;
    private final PaymentGatewaySimulator simulator;

    public PaymentController(PaymentService paymentService, PaymentGatewaySimulator simulator) {
        this.paymentService = paymentService;
        this.simulator = simulator;
    }

    public record PaymentResponse(UUID id, UUID orderId, BigDecimal amount, PaymentStatus status,
                                  String failureReason, Instant createdAt) {
        static PaymentResponse from(Payment p) {
            return new PaymentResponse(p.getId(), p.getOrderId(), p.getAmount(), p.getStatus(),
                    p.getFailureReason(), p.getCreatedAt());
        }
    }

    public record SimulationUpdate(SimulationMode mode, Double failureRate, Long latencyMs) {
    }

    @GetMapping("/{orderId}")
    @Operation(summary = "Get the payment for an order")
    public ResponseEntity<PaymentResponse> byOrder(@PathVariable UUID orderId) {
        return ResponseEntity.of(paymentService.findByOrderId(orderId).map(PaymentResponse::from));
    }

    @GetMapping("/simulation")
    @Operation(summary = "Show the current payment gateway simulation settings")
    public PaymentGatewaySimulator.Settings simulation() {
        return simulator.settings();
    }

    @PutMapping("/simulation")
    @Operation(summary = "Change the gateway simulation at runtime",
            description = "mode: SUCCESS | FAILURE | RANDOM | TIMEOUT. Omitted fields are left unchanged.")
    public PaymentGatewaySimulator.Settings updateSimulation(@RequestBody SimulationUpdate update) {
        return simulator.update(update.mode(), update.failureRate(), update.latencyMs());
    }
}
