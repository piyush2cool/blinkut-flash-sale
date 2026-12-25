package com.blinkut.payment;

import java.util.List;
import java.util.UUID;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@ConditionalOnProperty(name = "app.role", havingValue = "payment")
public class PaymentJobQueue {
    private final JdbcTemplate jdbc;

    public PaymentJobQueue(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Transactional
    public void enqueue(
            UUID orderId,
            UUID paymentEventId,
            UUID webhookEventId,
            String outcome,
            String correlationId,
            long delayMillis) {
        jdbc.update("""
                INSERT INTO payment_jobs
                    (order_id, payment_event_id, webhook_event_id, callback_status,
                     correlation_id, status, available_at)
                VALUES (?, ?, ?, ?, ?, 'PENDING', now() + (? * interval '1 millisecond'))
                ON CONFLICT (order_id) DO NOTHING
                """, orderId, paymentEventId, webhookEventId, outcome,
                correlationId, delayMillis);
    }

    @Transactional
    public List<PaymentJob> claimDue(int batchSize) {
        List<PaymentJob> jobs = jdbc.query("""
                SELECT order_id, payment_event_id, webhook_event_id, callback_status,
                       correlation_id, attempts
                FROM payment_jobs
                WHERE (status = 'PENDING' AND available_at <= now())
                   OR (status = 'PROCESSING' AND lease_until <= now())
                ORDER BY available_at, order_id
                LIMIT ?
                FOR UPDATE SKIP LOCKED
                """, (rs, rowNum) -> new PaymentJob(
                rs.getObject("order_id", UUID.class),
                rs.getObject("payment_event_id", UUID.class),
                rs.getObject("webhook_event_id", UUID.class),
                rs.getString("callback_status"),
                rs.getString("correlation_id"),
                rs.getInt("attempts") + 1), batchSize);
        for (PaymentJob job : jobs) {
            jdbc.update("""
                    UPDATE payment_jobs
                    SET status = 'PROCESSING', attempts = ?, lease_until = now() + interval '30 seconds',
                        updated_at = now()
                    WHERE order_id = ?
                    """, job.attempts(), job.orderId());
        }
        return jobs;
    }

    @Transactional
    public void complete(UUID orderId) {
        jdbc.update("""
                UPDATE payment_jobs
                SET status = 'COMPLETED', lease_until = NULL, last_error = NULL, updated_at = now()
                WHERE order_id = ? AND status = 'PROCESSING'
                """, orderId);
    }

    @Transactional
    public void retry(UUID orderId, int attempts, String errorType) {
        if (attempts >= 8) {
            jdbc.update("""
                    UPDATE payment_jobs
                    SET status = 'DEAD', lease_until = NULL, last_error = ?, updated_at = now()
                    WHERE order_id = ? AND status = 'PROCESSING'
                    """, errorType, orderId);
            return;
        }
        long backoffMillis = Math.min(30_000L, 250L << Math.min(attempts - 1, 7));
        jdbc.update("""
                UPDATE payment_jobs
                SET status = 'PENDING', lease_until = NULL, last_error = ?,
                    available_at = now() + (? * interval '1 millisecond'), updated_at = now()
                WHERE order_id = ? AND status = 'PROCESSING'
                """, errorType, backoffMillis, orderId);
    }

    @Transactional
    public boolean replay(UUID orderId) {
        return jdbc.update("""
                UPDATE payment_jobs
                SET status = 'PENDING', attempts = 0, lease_until = NULL,
                    last_error = NULL, available_at = now(), updated_at = now()
                WHERE order_id = ? AND status = 'DEAD'
                """, orderId) == 1;
    }

    @Transactional
    public void dead(UUID orderId, String errorType) {
        jdbc.update("""
                UPDATE payment_jobs
                SET status = 'DEAD', lease_until = NULL, last_error = ?, updated_at = now()
                WHERE order_id = ? AND status = 'PROCESSING'
                """, errorType, orderId);
    }

    public record PaymentJob(
            UUID orderId,
            UUID paymentEventId,
            UUID webhookEventId,
            String outcome,
            String correlationId,
            int attempts) {
    }
}
