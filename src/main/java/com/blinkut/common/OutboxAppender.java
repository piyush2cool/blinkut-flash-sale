package com.blinkut.common;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import org.slf4j.MDC;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

@Component
public class OutboxAppender {
    private final JdbcTemplate jdbc;
    private final ObjectMapper objectMapper;

    public OutboxAppender(JdbcTemplate jdbc, ObjectMapper objectMapper) {
        this.jdbc = jdbc;
        this.objectMapper = objectMapper;
    }

    public void append(
            String eventType,
            String aggregateType,
            String aggregateId,
            long sequence,
            String partitionKey,
            Map<String, ?> payload,
            String correlationId) {
        UUID eventId = UUID.randomUUID();
        EventEnvelope envelope = new EventEnvelope(
                1, eventId, eventType, Instant.now(), aggregateType, aggregateId,
                sequence, partitionKey, correlationId == null ? "none" : correlationId, payload);
        try {
            jdbc.update("""
                    INSERT INTO outbox
                        (id, event_type, aggregate_id, aggregate_sequence, partition_key, correlation_id, payload)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    eventId, eventType, aggregateId, sequence, partitionKey,
                    envelope.correlation_id(), objectMapper.writeValueAsString(envelope));
        } catch (JsonProcessingException exception) {
            throw new IllegalStateException("Could not serialize outbox event " + eventId, exception);
        }
    }

    public static String currentCorrelationId() {
        String correlationId = MDC.get("correlationId");
        return correlationId == null ? "none" : correlationId;
    }
}
