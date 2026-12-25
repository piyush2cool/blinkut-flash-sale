package com.blinkut.checkout;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.blinkut.common.DomainException;
import com.blinkut.common.TokenService;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class PaymentWebhookVerifierTest {
    private final String secret = "replace-with-a-local-webhook-signing-secret";
    private final PaymentWebhookVerifier verifier = new PaymentWebhookVerifier(
            new ObjectMapper(), secret);

    @Test
    void acceptsValidRawBodySignature() throws Exception {
        UUID eventId = UUID.randomUUID();
        UUID orderId = UUID.randomUUID();
        String body = new ObjectMapper().writeValueAsString(Map.of(
                "event_id", eventId, "order_id", orderId, "status", "PAID"));
        long timestamp = Instant.now().getEpochSecond();
        String signature = signature(timestamp, body);

        PaymentWebhookVerifier.PaymentWebhook result = verifier.verify(body, signature);

        assertEquals(eventId, result.eventId());
        assertEquals(orderId, result.orderId());
        assertEquals("PAID", result.status());
    }

    @Test
    void rejectsModifiedBodyAndExpiredTimestamp() throws Exception {
        String body = new ObjectMapper().writeValueAsString(Map.of(
                "event_id", UUID.randomUUID(), "order_id", UUID.randomUUID(), "status", "PAID"));
        long timestamp = Instant.now().getEpochSecond();

        DomainException bodyError = assertThrows(
                DomainException.class, () -> verifier.verify(body + " ", signature(timestamp, body)));
        DomainException timeError = assertThrows(
                DomainException.class, () -> verifier.verify(body, signature(timestamp - 301, body)));

        assertEquals(401, bodyError.status().value());
        assertEquals(401, timeError.status().value());
    }

    @Test
    void acceptsUppercaseHexSignature() throws Exception {
        UUID eventId = UUID.randomUUID();
        UUID orderId = UUID.randomUUID();
        String body = new ObjectMapper().writeValueAsString(Map.of(
                "event_id", eventId, "order_id", orderId, "status", "PAID"));
        long timestamp = Instant.now().getEpochSecond();
        String upperSignature = "t=" + timestamp + ",v1="
                + TokenService.hmac(secret, timestamp + "." + body).toUpperCase();

        PaymentWebhookVerifier.PaymentWebhook result = verifier.verify(body, upperSignature);

        assertEquals(orderId, result.orderId());
        assertEquals("PAID", result.status());
    }

    private String signature(long timestamp, String body) {
        return "t=" + timestamp + ",v1=" + TokenService.hmac(secret, timestamp + "." + body);
    }
}
