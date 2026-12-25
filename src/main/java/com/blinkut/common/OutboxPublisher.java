package com.blinkut.common;

import java.util.List;
import java.util.Map;
import java.util.ArrayList;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;

@Component
@ConditionalOnProperty(name = "app.outbox.enabled", havingValue = "true")
public class OutboxPublisher {
    private final JdbcTemplate jdbc;
    private final KafkaTemplate<String, String> kafka;
    private final String topic;

    public OutboxPublisher(
            JdbcTemplate jdbc,
            KafkaTemplate<String, String> kafka,
            @Value("${app.event-topic}") String topic) {
        this.jdbc = jdbc;
        this.kafka = kafka;
        this.topic = topic;
    }

    @Scheduled(fixedDelay = 20)
    @Transactional
    public void publishBatch() throws Exception {
        Boolean ownsRelay = jdbc.queryForObject(
                "SELECT pg_try_advisory_xact_lock(7142082601)", Boolean.class);
        if (!Boolean.TRUE.equals(ownsRelay)) {
            return;
        }
        List<Map<String, Object>> rows = jdbc.queryForList("""
                SELECT id, partition_key, payload
                FROM outbox
                WHERE published_at IS NULL
                ORDER BY outbox_sequence
                LIMIT 500
                FOR UPDATE
                """);
        List<CompletableFuture<?>> acknowledgements = new ArrayList<>(rows.size());
        for (Map<String, Object> row : rows) {
            acknowledgements.add(kafka.send(
                    topic, (String) row.get("partition_key"), (String) row.get("payload")));
        }
        CompletableFuture.allOf(acknowledgements.toArray(CompletableFuture[]::new))
                .get(5, TimeUnit.SECONDS);
        jdbc.batchUpdate("UPDATE outbox SET published_at = now() WHERE id = ?", rows,
                rows.size(), (statement, row) -> statement.setObject(1, row.get("id")));
    }
}
