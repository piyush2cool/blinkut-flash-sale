package com.blinkut.catalog;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.blinkut.common.DomainException;
import com.blinkut.common.EventEnvelope;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.sql.ResultSet;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.ResultSetExtractor;
import org.springframework.jdbc.core.RowMapper;

class CatalogBonusAndSchemaTest {
    private final ObjectMapper objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());

    @Test
    @SuppressWarnings("unchecked")
    void nearestStoreRanksByHaversineDistanceWhenCoordinatesExist() {
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        when(jdbc.query(anyString(), any(ResultSetExtractor.class), eq("store-1")))
                .thenReturn(Map.of("lat", 12.9784, "lon", 77.6408));
        when(jdbc.query(anyString(), any(RowMapper.class), eq("prod-1"), eq(2L)))
                .thenReturn(List.of(
                        new CatalogController.NearestCandidate("store-4", "Whitefield", 10, 11.87),
                        new CatalogController.NearestCandidate("store-2", "Koramangala", 4, 5.12)));

        CatalogController controller = new CatalogController(jdbc, mock(StringRedisTemplate.class), objectMapper);
        CatalogController.NearestStoreResponse response = controller.nearestStore("store-1", "prod-1", 2);

        assertEquals("store-2", response.fulfilled_by_store_id());
        assertEquals("distance", response.ranking_mode());
        assertEquals(false, response.in_requested_store());
        assertEquals(2, response.candidates().size());
    }

    @Test
    @SuppressWarnings("unchecked")
    void nearestStoreReturns404WhenNoStoreHasStock() {
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        when(jdbc.query(anyString(), any(ResultSetExtractor.class), eq("store-1"))).thenReturn(null);
        when(jdbc.query(anyString(), any(RowMapper.class), eq("prod-1"), eq(5L))).thenReturn(List.of());

        CatalogController controller = new CatalogController(jdbc, mock(StringRedisTemplate.class), objectMapper);
        DomainException ex = assertThrows(DomainException.class,
                () -> controller.nearestStore("store-1", "prod-1", 5));

        assertEquals(HttpStatus.NOT_FOUND, ex.status());
    }

    @Test
    @SuppressWarnings("unchecked")
    void restockSuggestionsComputeVelocityAndUrgency() throws Exception {
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        when(jdbc.query(anyString(), any(RowMapper.class), eq("store-1"), any(Timestamp.class), eq("store-1")))
                .thenAnswer(invocation -> {
                    RowMapper<CatalogController.RestockSuggestion> mapper = invocation.getArgument(1);
                    ResultSet critical = mock(ResultSet.class);
                    when(critical.getString("product_id")).thenReturn("hot-item");
                    when(critical.getLong("stock")).thenReturn(100L);
                    when(critical.getLong("reserved")).thenReturn(10L);
                    when(critical.getLong("sold")).thenReturn(85L);
                    when(critical.getLong("available")).thenReturn(5L);
                    when(critical.getLong("recent_units")).thenReturn(20L);

                    ResultSet healthy = mock(ResultSet.class);
                    when(healthy.getString("product_id")).thenReturn("steady-item");
                    when(healthy.getLong("stock")).thenReturn(100L);
                    when(healthy.getLong("reserved")).thenReturn(0L);
                    when(healthy.getLong("sold")).thenReturn(10L);
                    when(healthy.getLong("available")).thenReturn(90L);
                    when(healthy.getLong("recent_units")).thenReturn(10L);

                    return List.of(mapper.mapRow(critical, 0), mapper.mapRow(healthy, 1));
                });

        CatalogController controller = new CatalogController(jdbc, mock(StringRedisTemplate.class), objectMapper);
        CatalogController.RestockSuggestionsResponse response = controller.restockSuggestions("store-1", 60, 4);

        CatalogController.RestockSuggestion hot = response.suggestions().get(0);
        assertEquals("CRITICAL", hot.urgency());
        assertEquals(20.0, hot.velocity_per_hour());
        assertEquals(75L, hot.suggested_restock_qty());
        assertTrue(hot.estimated_stockout_hours() < 1.0);

        CatalogController.RestockSuggestion steady = response.suggestions().get(1);
        assertEquals("HEALTHY", steady.urgency());
        assertEquals(0L, steady.suggested_restock_qty());
    }

    @Test
    void catalogConsumerRejectsUnknownSchemaVersionForDlq() throws Exception {
        CatalogEventConsumer consumer = new CatalogEventConsumer(
                objectMapper, mock(JdbcTemplate.class), mock(StringRedisTemplate.class));
        EventEnvelope event = new EventEnvelope(
                99, UUID.randomUUID(), "InventoryChanged", Instant.now(),
                "inventory", "store-1:prod-1", 1, "store-1:prod-1", "corr-1", Map.of());

        assertThrows(IllegalArgumentException.class,
                () -> consumer.consume(objectMapper.writeValueAsString(event)));
    }
}
