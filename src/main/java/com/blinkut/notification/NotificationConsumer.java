package com.blinkut.notification;

import com.blinkut.common.EventEnvelope;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Component
@ConditionalOnProperty(name = "app.role", havingValue = "notification")
public class NotificationConsumer {
    private static final Logger log = LoggerFactory.getLogger(NotificationConsumer.class);
    private final ObjectMapper objectMapper;
    private final JdbcTemplate jdbc;

    public NotificationConsumer(ObjectMapper objectMapper, JdbcTemplate jdbc) {
        this.objectMapper = objectMapper;
        this.jdbc = jdbc;
    }

    @KafkaListener(topics = "${app.event-topic}", groupId = "blinkut-notifications-v1")
    @Transactional
    public void consume(String rawEvent) throws Exception {
        EventEnvelope event = objectMapper.readValue(rawEvent, EventEnvelope.class);
        if (event.event_type().equals("OrderConfirmed") || event.event_type().equals("OrderCancelled")) {
            if (event.schema_version() != 1) {
                throw new IllegalArgumentException(
                        "unsupported schema_version for notification consumer: " + event.schema_version());
            }
            int inserted = jdbc.update("""
                    INSERT INTO consumer_inbox (consumer_name, event_id)
                    VALUES ('notifications', ?)
                    ON CONFLICT DO NOTHING
                    """, event.event_id());
            if (inserted == 0) {
                return;
            }
            log.info("customer_notification event_id={} event_type={} aggregate_id={} correlation_id={}",
                    event.event_id(), event.event_type(), event.aggregate_id(), event.correlation_id());
        }
    }
}
