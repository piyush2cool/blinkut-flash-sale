package com.blinkut.catalog;

import com.blinkut.common.EventEnvelope;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

@Component
@ConditionalOnProperty(name = "app.role", havingValue = "catalog")
public class CatalogEventConsumer {
    private static final Logger log = LoggerFactory.getLogger(CatalogEventConsumer.class);
    private final ObjectMapper objectMapper;
    private final JdbcTemplate jdbc;
    private final StringRedisTemplate redis;

    public CatalogEventConsumer(
            ObjectMapper objectMapper,
            JdbcTemplate jdbc,
            StringRedisTemplate redis) {
        this.objectMapper = objectMapper;
        this.jdbc = jdbc;
        this.redis = redis;
    }

    @KafkaListener(topics = "${app.event-topic}", groupId = "blinkut-catalog-v1")
    @Transactional
    public void consume(String rawEvent) throws Exception {
        EventEnvelope event = objectMapper.readValue(rawEvent, EventEnvelope.class);
        if (!event.event_type().equals("InventoryChanged")) {
            return;
        }
        if (event.schema_version() != 1) {
            throw new IllegalArgumentException(
                    "unsupported schema_version for catalog consumer: " + event.schema_version());
        }
        int inserted = jdbc.update("""
                INSERT INTO consumer_inbox (consumer_name, event_id)
                VALUES ('catalog', ?)
                ON CONFLICT DO NOTHING
                """, event.event_id());
        if (inserted == 0) {
            return;
        }
        var payload = objectMapper.valueToTree(event.payload());
        String storeId = payload.path("store_id").asText();
        String productId = payload.path("product_id").asText();
        long sequence = event.aggregate_sequence();
        Long currentSequence = jdbc.query("""
                SELECT event_sequence FROM catalog_products WHERE store_id = ? AND product_id = ?
                """, rs -> rs.next() ? rs.getLong(1) : null, storeId, productId);
        if (currentSequence != null && sequence > currentSequence + 1) {
            log.warn("Catalog event sequence gap store={} product={} previous={} received={}",
                    storeId, productId, currentSequence, sequence);
        }
        jdbc.update("""
                INSERT INTO catalog_products
                    (store_id, product_id, stock, reserved, sold, available, event_sequence, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (store_id, product_id) DO UPDATE SET
                    stock = EXCLUDED.stock,
                    reserved = EXCLUDED.reserved,
                    sold = EXCLUDED.sold,
                    available = EXCLUDED.available,
                    event_sequence = EXCLUDED.event_sequence,
                    updated_at = EXCLUDED.updated_at
                WHERE catalog_products.event_sequence < EXCLUDED.event_sequence
                """,
                storeId, productId, payload.path("stock").asLong(),
                payload.path("reserved").asLong(), payload.path("sold").asLong(),
                payload.path("available").asLong(), sequence,
                Instant.parse(payload.path("updated_at").asText()));
        String cacheKey = "catalog:store:" + storeId;
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                try {
                    redis.delete(cacheKey);
                } catch (RuntimeException exception) {
                    log.warn("catalog_cache_invalidate_failed store={} event_id={}",
                            storeId, event.event_id(), exception);
                }
            }
        });
        log.info("catalog_read_model_updated event_id={} store={} product={} sequence={}",
                event.event_id(), storeId, productId, sequence);
    }
}
