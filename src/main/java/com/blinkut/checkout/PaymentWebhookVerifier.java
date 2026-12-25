package com.blinkut.checkout;

import com.blinkut.common.DomainException;
import com.blinkut.common.TokenService;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.Locale;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;

@Component
public class PaymentWebhookVerifier {
    private final ObjectMapper objectMapper;
    private final String secret;

    public PaymentWebhookVerifier(
            ObjectMapper objectMapper,
            @Value("${app.payment-webhook-secret}") String secret) {
        this.objectMapper = objectMapper;
        this.secret = secret;
    }

    public PaymentWebhook verify(String body, String signature) {
        if (signature == null || !signature.matches("t=[0-9]{1,12},v1=[a-fA-F0-9]{64}")) {
            throw new DomainException(HttpStatus.UNAUTHORIZED, "invalid webhook signature");
        }
        String[] parts = signature.split(",", 2);
        long timestamp = Long.parseLong(parts[0].substring(2));
        if (Math.abs(Instant.now().getEpochSecond() - timestamp) > 300) {
            throw new DomainException(HttpStatus.UNAUTHORIZED, "webhook signature timestamp expired");
        }
        String expected = TokenService.hmac(secret, timestamp + "." + body);
        if (!TokenService.constantTimeEquals(expected, parts[1].substring(3).toLowerCase(Locale.ROOT))) {
            throw new DomainException(HttpStatus.UNAUTHORIZED, "invalid webhook signature");
        }
        try {
            var json = objectMapper.readTree(body);
            String status = json.path("status").asText();
            if (!status.equals("PAID") && !status.equals("FAILED")) {
                throw new DomainException(HttpStatus.BAD_REQUEST, "webhook status must be PAID or FAILED");
            }
            return new PaymentWebhook(UUID.fromString(json.path("event_id").asText()),
                    UUID.fromString(json.path("order_id").asText()), status);
        } catch (java.io.IOException | IllegalArgumentException | NullPointerException exception) {
            throw new DomainException(HttpStatus.BAD_REQUEST, "invalid payment webhook body");
        }
    }

    public record PaymentWebhook(UUID eventId, UUID orderId, String status) {
    }
}
