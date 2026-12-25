package com.blinkut.inventory;

import com.blinkut.common.DomainException;
import com.blinkut.common.OutboxAppender;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class InventoryService {
    private final JdbcTemplate jdbc;
    private final OutboxAppender outbox;
    private final long reservationTtlSeconds;

    public InventoryService(
            JdbcTemplate jdbc,
            OutboxAppender outbox,
            @Value("${app.reservation-ttl-seconds}") long reservationTtlSeconds) {
        this.jdbc = jdbc;
        this.outbox = outbox;
        if (reservationTtlSeconds <= 0) {
            throw new IllegalArgumentException("reservation TTL must be positive");
        }
        this.reservationTtlSeconds = reservationTtlSeconds;
    }

    @Transactional
    public void seed(String storeId, String productId, long stock) {
        if (storeId == null || storeId.isBlank() || productId == null || productId.isBlank()
                || stock < 0) {
            throw new DomainException(HttpStatus.BAD_REQUEST, "store_id, product_id and non-negative stock are required");
        }
        jdbc.update("DELETE FROM orders WHERE store_id = ? AND product_id = ?", storeId, productId);
        jdbc.update("DELETE FROM reservations WHERE store_id = ? AND product_id = ?", storeId, productId);
        jdbc.update("""
                INSERT INTO inventory (store_id, product_id, stock, reserved, sold, event_sequence, updated_at)
                VALUES (?, ?, ?, 0, 0, 1, now())
                ON CONFLICT (store_id, product_id) DO UPDATE SET
                    stock = EXCLUDED.stock, reserved = 0, sold = 0,
                    event_sequence = inventory.event_sequence + 1, updated_at = now()
                """, storeId, productId, stock);
        appendStockEvent(storeId, productId, OutboxAppender.currentCorrelationId());
    }

    @Transactional
    public Reservation reserve(String storeId, String productId, long quantity, String userId) {
        if (quantity <= 0) {
            throw new DomainException(HttpStatus.BAD_REQUEST, "qty must be greater than zero");
        }
        var rows = jdbc.query("""
                SELECT stock, reserved, sold
                FROM inventory WHERE store_id = ? AND product_id = ?
                FOR UPDATE
                """, (rs, rowNum) -> new long[] {
                rs.getLong("stock"), rs.getLong("reserved"), rs.getLong("sold")
        }, storeId, productId);
        if (rows.isEmpty()) {
            throw new DomainException(HttpStatus.CONFLICT, "product is sold out");
        }
        long[] counts = rows.get(0);
        if (counts[0] - counts[1] - counts[2] < quantity) {
            throw new DomainException(HttpStatus.CONFLICT, "product is sold out");
        }
        UUID id = UUID.randomUUID();
        Instant expiresAt = Instant.now().plusSeconds(reservationTtlSeconds);
        jdbc.update("""
                INSERT INTO reservations (id, store_id, product_id, user_id, quantity, status, expires_at)
                VALUES (?, ?, ?, ?, ?, 'RESERVED', ?)
                """, id, storeId, productId, userId, quantity, Timestamp.from(expiresAt));
        jdbc.update("""
                UPDATE inventory SET reserved = reserved + ?, event_sequence = event_sequence + 1, updated_at = now()
                WHERE store_id = ? AND product_id = ?
                """, quantity, storeId, productId);
        appendStockEvent(storeId, productId, OutboxAppender.currentCorrelationId());
        return new Reservation(id, storeId, productId, userId, quantity, "RESERVED", expiresAt);
    }

    @Transactional(readOnly = true)
    public Reservation get(UUID reservationId) {
        return jdbc.query("""
                SELECT id, store_id, product_id, user_id, quantity, status, expires_at
                FROM reservations WHERE id = ?
                """, rs -> rs.next() ? new Reservation(
                rs.getObject("id", UUID.class), rs.getString("store_id"), rs.getString("product_id"),
                rs.getString("user_id"), rs.getLong("quantity"), rs.getString("status"),
                rs.getTimestamp("expires_at").toInstant()) : null, reservationId);
    }

    @Transactional(readOnly = true)
    public Map<String, Object> summary(String storeId, String productId) {
        return jdbc.query("""
                SELECT stock, reserved, sold, stock - reserved - sold AS available
                FROM inventory WHERE store_id = ? AND product_id = ?
                """, rs -> {
            if (!rs.next()) {
                throw new DomainException(HttpStatus.NOT_FOUND, "product inventory not found");
            }
            return Map.of("stock", rs.getLong("stock"), "reserved", rs.getLong("reserved"),
                    "sold", rs.getLong("sold"), "available", rs.getLong("available"));
        }, storeId, productId);
    }

    @Transactional
    public Reservation confirm(UUID reservationId) {
        Reservation reservation = lockReservation(reservationId);
        if (reservation.status().equals("CONFIRMED")) {
            return reservation;
        }
        if (!reservation.status().equals("RESERVED") || !reservation.expiresAt().isAfter(Instant.now())) {
            throw new DomainException(HttpStatus.CONFLICT, "reservation is no longer active");
        }
        jdbc.update("""
                UPDATE reservations SET status = 'CONFIRMED', updated_at = now() WHERE id = ?
                """, reservationId);
        jdbc.update("""
                UPDATE inventory SET reserved = reserved - ?, sold = sold + ?,
                    event_sequence = event_sequence + 1, updated_at = now()
                WHERE store_id = ? AND product_id = ?
                """, reservation.quantity(), reservation.quantity(), reservation.storeId(), reservation.productId());
        appendStockEvent(reservation.storeId(), reservation.productId(), OutboxAppender.currentCorrelationId());
        return withStatus(reservation, "CONFIRMED");
    }

    @Transactional
    public Reservation release(UUID reservationId) {
        Reservation reservation = lockReservation(reservationId);
        if (!reservation.status().equals("RESERVED")) {
            return reservation;
        }
        releaseLocked(reservation);
        return withStatus(reservation, "RELEASED");
    }

    @Transactional
    public int expireReservations() {
        var expired = jdbc.query("""
                SELECT id FROM reservations
                WHERE status = 'RESERVED' AND expires_at <= now()
                ORDER BY expires_at
                LIMIT 200
                FOR UPDATE SKIP LOCKED
                """, (rs, rowNum) -> rs.getObject("id", UUID.class));
        for (UUID id : expired) {
            Reservation reservation = lockReservation(id);
            if (reservation.status().equals("RESERVED")) {
                releaseLocked(reservation);
            }
        }
        return expired.size();
    }

    private Reservation lockReservation(UUID id) {
        return jdbc.query("""
                SELECT id, store_id, product_id, user_id, quantity, status, expires_at
                FROM reservations WHERE id = ? FOR UPDATE
                """, rs -> {
            if (!rs.next()) {
                throw new DomainException(HttpStatus.NOT_FOUND, "reservation not found");
            }
            return new Reservation(
                    rs.getObject("id", UUID.class), rs.getString("store_id"), rs.getString("product_id"),
                    rs.getString("user_id"), rs.getLong("quantity"), rs.getString("status"),
                    rs.getTimestamp("expires_at").toInstant());
        }, id);
    }

    private void releaseLocked(Reservation reservation) {
        jdbc.update("UPDATE reservations SET status = 'RELEASED', updated_at = now() WHERE id = ?",
                reservation.id());
        jdbc.update("""
                UPDATE inventory SET reserved = reserved - ?, event_sequence = event_sequence + 1, updated_at = now()
                WHERE store_id = ? AND product_id = ?
                """, reservation.quantity(), reservation.storeId(), reservation.productId());
        appendStockEvent(reservation.storeId(), reservation.productId(), OutboxAppender.currentCorrelationId());
    }

    private void appendStockEvent(String storeId, String productId, String correlationId) {
        Map<String, Object> stock = jdbc.queryForMap("""
                SELECT stock, reserved, sold, event_sequence, updated_at
                FROM inventory WHERE store_id = ? AND product_id = ?
                """, storeId, productId);
        long available = ((Number) stock.get("stock")).longValue()
                - ((Number) stock.get("reserved")).longValue()
                - ((Number) stock.get("sold")).longValue();
        String aggregateId = storeId + ":" + productId;
        outbox.append("InventoryChanged", "inventory", aggregateId,
                ((Number) stock.get("event_sequence")).longValue(), aggregateId,
                Map.of("store_id", storeId, "product_id", productId,
                        "stock", stock.get("stock"), "reserved", stock.get("reserved"),
                        "sold", stock.get("sold"), "available", available,
                        "updated_at", stock.get("updated_at")),
                correlationId);
    }

    private Reservation withStatus(Reservation source, String status) {
        return new Reservation(source.id(), source.storeId(), source.productId(), source.userId(),
                source.quantity(), status, source.expiresAt());
    }

    public record Reservation(
            UUID id, String storeId, String productId, String userId,
            long quantity, String status, Instant expiresAt) {
    }
}
