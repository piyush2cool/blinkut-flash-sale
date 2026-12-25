package com.blinkut.checkout;

import com.blinkut.common.DomainException;
import com.blinkut.common.OutboxAppender;
import com.blinkut.common.ServiceHeaders;
import com.blinkut.inventory.InventoryService.Reservation;
import com.blinkut.checkout.PaymentWebhookVerifier.PaymentWebhook;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.client.HttpStatusCodeException;
import org.springframework.web.client.RestTemplate;

@Service
@ConditionalOnProperty(name = "app.role", havingValue = "checkout")
public class CheckoutService {
    private static final Logger log = LoggerFactory.getLogger(CheckoutService.class);
    private final JdbcTemplate jdbc;
    private final RestTemplate http;
    private final ServiceHeaders serviceHeaders;
    private final OutboxAppender outbox;
    private final PaymentWebhookVerifier webhookVerifier;
    private final String inventoryUrl;
    private final long paymentTimeoutSeconds;
    private final TransactionTemplate transactionTemplate;

    @Autowired
    public CheckoutService(
            JdbcTemplate jdbc,
            RestTemplate http,
            ServiceHeaders serviceHeaders,
            OutboxAppender outbox,
            PaymentWebhookVerifier webhookVerifier,
            TransactionTemplate transactionTemplate,
            @Value("${app.inventory-url}") String inventoryUrl,
            @Value("${app.payment-timeout-seconds}") long paymentTimeoutSeconds) {
        this.jdbc = jdbc;
        this.http = http;
        this.serviceHeaders = serviceHeaders;
        this.outbox = outbox;
        this.webhookVerifier = webhookVerifier;
        this.transactionTemplate = transactionTemplate;
        this.inventoryUrl = inventoryUrl;
        if (paymentTimeoutSeconds <= 0) {
            throw new IllegalArgumentException("payment timeout must be positive");
        }
        this.paymentTimeoutSeconds = paymentTimeoutSeconds;
    }

    CheckoutService(
            JdbcTemplate jdbc,
            RestTemplate http,
            ServiceHeaders serviceHeaders,
            OutboxAppender outbox,
            PaymentWebhookVerifier webhookVerifier,
            String inventoryUrl,
            long paymentTimeoutSeconds) {
        this(jdbc, http, serviceHeaders, outbox, webhookVerifier, null, inventoryUrl, paymentTimeoutSeconds);
    }

    @Transactional
    public OrderView createOrder(UUID reservationId, String idempotencyKey, String userId, String correlationId) {
        if (idempotencyKey == null || idempotencyKey.isBlank() || idempotencyKey.length() > 200) {
            throw new DomainException(HttpStatus.BAD_REQUEST, "a valid Idempotency-Key header is required");
        }
        ExistingOrder existing = findByIdempotencyKey(userId, idempotencyKey);
        if (existing != null) {
            if (!existing.reservationId().equals(reservationId)) {
                throw new DomainException(HttpStatus.CONFLICT, "Idempotency-Key is already used with a different reservation_id");
            }
            return new OrderView(existing.id(), existing.status(), existing.cancelReason());
        }
        Reservation reservation = http.exchange(
                inventoryUrl + "/internal/reservations/" + reservationId,
                HttpMethod.GET, new HttpEntity<>(serviceHeaders.create(correlationId, userId)),
                Reservation.class).getBody();
        if (reservation == null) {
            throw new DomainException(HttpStatus.NOT_FOUND, "reservation not found");
        }
        if (!reservation.userId().equals(userId)) {
            throw new DomainException(HttpStatus.FORBIDDEN, "reservation belongs to another user");
        }
        if (!reservation.status().equals("RESERVED") || !reservation.expiresAt().isAfter(Instant.now())) {
            throw new DomainException(HttpStatus.CONFLICT, "reservation is no longer active");
        }
        UUID orderId = UUID.randomUUID();
        int inserted = jdbc.update("""
                INSERT INTO orders
                    (id, reservation_id, store_id, product_id, user_id, quantity,
                     idempotency_key, status, payment_deadline)
                VALUES (?, ?, ?, ?, ?, ?, ?, 'PENDING_PAYMENT', ?)
                ON CONFLICT DO NOTHING
                """,
                orderId, reservationId, reservation.storeId(), reservation.productId(), userId,
                reservation.quantity(), idempotencyKey,
                Timestamp.from(Instant.now().plusSeconds(paymentTimeoutSeconds)));
        if (inserted == 0) {
            ExistingOrder duplicate = findByIdempotencyKey(userId, idempotencyKey);
            if (duplicate != null) {
                if (!duplicate.reservationId().equals(reservationId)) {
                    throw new DomainException(HttpStatus.CONFLICT, "Idempotency-Key is already used with a different reservation_id");
                }
                return new OrderView(duplicate.id(), duplicate.status(), duplicate.cancelReason());
            }
            throw new DomainException(HttpStatus.CONFLICT, "reservation already has an order");
        }
        String partitionKey = reservation.storeId() + ":" + reservation.productId();
        outbox.append("OrderCreated", "order", orderId.toString(), 1, partitionKey,
                Map.of("order_id", orderId, "reservation_id", reservationId,
                        "store_id", reservation.storeId(), "product_id", reservation.productId(),
                        "quantity", reservation.quantity(), "user_id", userId),
                correlationId);
        return new OrderView(orderId, "PENDING_PAYMENT", null);
    }

    @Transactional(readOnly = true)
    public OrderView getOrder(UUID orderId, String userId) {
        List<OrderView> rows = jdbc.query("""
                SELECT id, status, cancel_reason, user_id
                FROM orders WHERE id = ?
                """, (rs, rowNum) -> {
            if (!rs.getString("user_id").equals(userId)) {
                throw new DomainException(HttpStatus.FORBIDDEN, "order belongs to another user");
            }
            return new OrderView(rs.getObject("id", UUID.class),
                    rs.getString("status"), rs.getString("cancel_reason"));
        }, orderId);
        if (rows.isEmpty()) {
            throw new DomainException(HttpStatus.NOT_FOUND, "order not found");
        }
        return rows.get(0);
    }

    @Transactional
    public void handlePaymentWebhook(String rawBody, String signature, String correlationId) {
        PaymentWebhook webhook = webhookVerifier.verify(rawBody, signature);
        int inserted = jdbc.update("""
                INSERT INTO payment_webhooks (event_id, order_id)
                VALUES (?, ?)
                ON CONFLICT DO NOTHING
                """, webhook.eventId(), webhook.orderId());
        if (inserted == 0) {
            return;
        }
        List<Map<String, Object>> rows = jdbc.queryForList("""
                SELECT id, reservation_id, store_id, product_id, status
                FROM orders WHERE id = ? FOR UPDATE
                """, webhook.orderId());
        if (rows.isEmpty()) {
            throw new DomainException(HttpStatus.NOT_FOUND, "order not found");
        }
        Map<String, Object> order = rows.get(0);
        String status = (String) order.get("status");
        UUID orderId = (UUID) order.get("id");
        UUID reservationId = (UUID) order.get("reservation_id");
        String partitionKey = order.get("store_id") + ":" + order.get("product_id");
        if (status.equals("CONFIRMED")) {
            return;
        }
        if (status.equals("CANCELLED")) {
            if (webhook.status().equals("PAID")) {
                appendOrderEvent("RefundRequested", orderId, partitionKey,
                        Map.of("order_id", orderId, "reason", "late_payment_after_cancellation"), correlationId);
            }
            return;
        }
        if (webhook.status().equals("FAILED")) {
            releaseReservation(reservationId, correlationId);
            cancelOrder(orderId, "PAYMENT_FAILED");
            appendOrderEvent("OrderCancelled", orderId, partitionKey,
                    Map.of("order_id", orderId, "reason", "PAYMENT_FAILED"), correlationId);
            return;
        }
        try {
            http.exchange(inventoryUrl + "/internal/reservations/" + reservationId + "/confirm",
                    HttpMethod.POST, new HttpEntity<>(serviceHeaders.create(correlationId)), String.class);
        } catch (HttpStatusCodeException exception) {
            if (exception.getStatusCode() != HttpStatus.CONFLICT) {
                throw exception;
            }
            releaseReservation(reservationId, correlationId);
            cancelOrder(orderId, "RESERVATION_EXPIRED");
            appendOrderEvent("RefundRequested", orderId, partitionKey,
                    Map.of("order_id", orderId, "reason", "reservation_expired_before_payment"), correlationId);
            appendOrderEvent("OrderCancelled", orderId, partitionKey,
                    Map.of("order_id", orderId, "reason", "RESERVATION_EXPIRED"), correlationId);
            return;
        }
        jdbc.update("UPDATE orders SET status = 'CONFIRMED', updated_at = now() WHERE id = ?", orderId);
        appendOrderEvent("OrderConfirmed", orderId, partitionKey,
                Map.of("order_id", orderId, "reservation_id", reservationId), correlationId);
        log.info("checkout_saga_completed order_id={} correlation_id={}", orderId, correlationId);
    }

    public int cancelTimedOutOrders() {
        List<Map<String, Object>> orders = jdbc.queryForList("""
                SELECT id, reservation_id, store_id, product_id
                FROM orders
                WHERE status = 'PENDING_PAYMENT' AND payment_deadline <= now()
                ORDER BY payment_deadline
                LIMIT 100
                """);
        int cancelled = 0;
        String correlationId = OutboxAppender.currentCorrelationId();
        for (Map<String, Object> order : orders) {
            UUID orderId = (UUID) order.get("id");
            UUID reservationId = (UUID) order.get("reservation_id");
            String partitionKey = order.get("store_id") + ":" + order.get("product_id");
            try {
                releaseReservation(reservationId, correlationId);
                boolean updated = runInTransaction(() -> {
                    int rows = jdbc.update("""
                            UPDATE orders SET status = 'CANCELLED', cancel_reason = ?, updated_at = now()
                            WHERE id = ? AND status = 'PENDING_PAYMENT'
                            """, "PAYMENT_TIMEOUT", orderId);
                    if (rows == 1) {
                        appendOrderEvent("OrderCancelled", orderId, partitionKey,
                                Map.of("order_id", orderId, "reason", "PAYMENT_TIMEOUT"),
                                correlationId);
                        return true;
                    }
                    return false;
                });
                if (updated) {
                    cancelled++;
                }
            } catch (RuntimeException exception) {
                log.warn("timeout_cancellation_failed order_id={} reservation_id={} correlation_id={}",
                        orderId, reservationId, correlationId, exception);
            }
        }
        return cancelled;
    }

    private void releaseReservation(UUID reservationId, String correlationId) {
        http.exchange(inventoryUrl + "/internal/reservations/" + reservationId + "/release",
                HttpMethod.POST, new HttpEntity<>(serviceHeaders.create(correlationId)), String.class);
    }

    private void cancelOrder(UUID orderId, String reason) {
        jdbc.update("""
                UPDATE orders SET status = 'CANCELLED', cancel_reason = ?, updated_at = now()
                WHERE id = ? AND status = 'PENDING_PAYMENT'
                """, reason, orderId);
    }

    private void appendOrderEvent(
            String eventType, UUID orderId, String partitionKey,
            Map<String, ?> payload, String correlationId) {
        Long sequence = jdbc.queryForObject("""
                UPDATE orders SET event_sequence = event_sequence + 1
                WHERE id = ?
                RETURNING event_sequence
                """, Long.class, orderId);
        outbox.append(eventType, "order", orderId.toString(),
                sequence == null ? 1L : sequence, partitionKey, payload, correlationId);
    }

    private <T> T runInTransaction(java.util.function.Supplier<T> action) {
        if (transactionTemplate == null) {
            return action.get();
        }
        return transactionTemplate.execute(status -> action.get());
    }

    private ExistingOrder findByIdempotencyKey(String userId, String key) {
        List<ExistingOrder> rows = jdbc.query("""
                SELECT id, reservation_id, status, cancel_reason
                FROM orders WHERE user_id = ? AND idempotency_key = ?
                """, (rs, rowNum) -> new ExistingOrder(rs.getObject("id", UUID.class),
                rs.getObject("reservation_id", UUID.class), rs.getString("status"),
                rs.getString("cancel_reason")), userId, key);
        return rows.isEmpty() ? null : rows.get(0);
    }

    private record ExistingOrder(UUID id, UUID reservationId, String status, String cancelReason) {
    }

    public record OrderView(UUID id, String status, String cancel_reason) {
    }
}
