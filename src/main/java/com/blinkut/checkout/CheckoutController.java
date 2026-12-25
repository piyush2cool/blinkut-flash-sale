package com.blinkut.checkout;

import com.blinkut.common.DomainException;
import java.util.Map;
import java.util.UUID;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/internal")
@ConditionalOnProperty(name = "app.role", havingValue = "checkout")
public class CheckoutController {
    private final CheckoutService checkout;

    public CheckoutController(CheckoutService checkout) {
        this.checkout = checkout;
    }

    @PostMapping("/checkout")
    public CheckoutService.OrderView create(
            @RequestBody CheckoutRequest request,
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey,
            @RequestHeader(value = "X-User-Id", required = false) String userId,
            @RequestHeader(value = "X-Correlation-Id", defaultValue = "none") String correlationId) {
        if (userId == null || userId.isBlank()) {
            throw new ResponseStatusException(HttpStatus.UNAUTHORIZED, "user identity is required");
        }
        if (request.reservation_id() == null || request.reservation_id().isBlank()) {
            throw new DomainException(HttpStatus.BAD_REQUEST, "reservation_id is required");
        }
        try {
            return checkout.createOrder(UUID.fromString(request.reservation_id()),
                    idempotencyKey, userId, correlationId);
        } catch (IllegalArgumentException exception) {
            throw new DomainException(HttpStatus.BAD_REQUEST, "reservation_id must be a UUID");
        }
    }

    @GetMapping("/orders/{id}")
    public CheckoutService.OrderView get(
            @PathVariable UUID id, @RequestHeader("X-User-Id") String userId) {
        return checkout.getOrder(id, userId);
    }

    @PostMapping("/payment-webhook")
    public Map<String, String> webhook(
            @RequestBody String rawBody,
            @RequestHeader(value = "X-Signature", required = false) String signature,
            @RequestHeader(value = "X-Correlation-Id", defaultValue = "none") String correlationId) {
        checkout.handlePaymentWebhook(rawBody, signature, correlationId);
        return Map.of("status", "accepted");
    }

    public record CheckoutRequest(String reservation_id) {
    }
}
