package com.blinkut.catalog;

import com.blinkut.common.DomainException;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/internal/stores")
@ConditionalOnProperty(name = "app.role", havingValue = "catalog")
public class CatalogController {
    private static final Logger log = LoggerFactory.getLogger(CatalogController.class);
    private final JdbcTemplate jdbc;
    private final StringRedisTemplate redis;
    private final ObjectMapper objectMapper;

    public CatalogController(JdbcTemplate jdbc, StringRedisTemplate redis, ObjectMapper objectMapper) {
        this.jdbc = jdbc;
        this.redis = redis;
        this.objectMapper = objectMapper;
    }

    @GetMapping("/{storeId}/products")
    public List<ProductView> products(@PathVariable String storeId) throws JsonProcessingException {
        String key = "catalog:store:" + storeId;
        try {
            String cached = redis.opsForValue().get(key);
            if (cached != null) {
                return objectMapper.readValue(cached,
                        objectMapper.getTypeFactory().constructCollectionType(List.class, ProductView.class));
            }
        } catch (RuntimeException exception) {
            log.warn("catalog_cache_read_failed store={} fallback=postgres", storeId, exception);
        }
        List<ProductView> products = jdbc.query("""
                SELECT store_id, product_id, stock, reserved, sold, available, updated_at
                FROM catalog_products WHERE store_id = ? ORDER BY product_id
                """, (rs, rowNum) -> new ProductView(
                rs.getString("store_id"), rs.getString("product_id"), rs.getLong("stock"),
                rs.getLong("reserved"), rs.getLong("sold"), rs.getLong("available"),
                rs.getTimestamp("updated_at").toInstant().toString()), storeId);
        try {
            redis.opsForValue().set(key, objectMapper.writeValueAsString(products),
                    java.time.Duration.ofSeconds(3));
        } catch (RuntimeException exception) {
            log.warn("catalog_cache_write_failed store={}", storeId, exception);
        }
        return products;
    }

    @GetMapping("/{storeId}/products/{productId}/nearest")
    public NearestStoreResponse nearestStore(
            @PathVariable String storeId,
            @PathVariable String productId,
            @RequestParam(defaultValue = "1") long qty) {
        if (qty <= 0) {
            throw new DomainException(HttpStatus.BAD_REQUEST, "qty must be greater than zero");
        }
        Map<String, Object> origin = jdbc.query("""
                SELECT latitude, longitude FROM stores WHERE store_id = ?
                """, rs -> rs.next() ? Map.of(
                "lat", rs.getDouble("latitude"),
                "lon", rs.getDouble("longitude")) : null, storeId);

        List<NearestCandidate> raw = jdbc.query("""
                SELECT c.store_id, c.available, s.name, s.latitude, s.longitude
                FROM catalog_products c
                LEFT JOIN stores s ON s.store_id = c.store_id
                WHERE c.product_id = ? AND c.available >= ?
                """, (rs, rowNum) -> {
            String candidateStoreId = rs.getString("store_id");
            Double lat = rs.getObject("latitude") == null ? null : rs.getDouble("latitude");
            Double lon = rs.getObject("longitude") == null ? null : rs.getDouble("longitude");
            Double distanceKm = null;
            if (origin != null && lat != null && lon != null) {
                distanceKm = Math.round(haversineKm(
                        (Double) origin.get("lat"), (Double) origin.get("lon"), lat, lon) * 100.0) / 100.0;
            }
            return new NearestCandidate(
                    candidateStoreId,
                    rs.getString("name"),
                    rs.getLong("available"),
                    distanceKm);
        }, productId, qty);

        if (raw.isEmpty()) {
            throw new DomainException(HttpStatus.NOT_FOUND, "no store has sufficient stock for product");
        }

        boolean hasDistance = raw.stream().anyMatch(candidate -> candidate.distance_km() != null);
        List<NearestCandidate> sorted = new ArrayList<>(raw);
        if (hasDistance) {
            sorted.sort(Comparator
                    .comparing((NearestCandidate c) -> c.distance_km() == null ? Double.MAX_VALUE : c.distance_km())
                    .thenComparing(Comparator.comparingLong(NearestCandidate::available).reversed())
                    .thenComparing(NearestCandidate::store_id));
        } else {
            sorted.sort(Comparator
                    .comparing((NearestCandidate c) -> !c.store_id().equals(storeId))
                    .thenComparing(Comparator.comparingLong(NearestCandidate::available).reversed())
                    .thenComparing(NearestCandidate::store_id));
        }

        NearestCandidate best = sorted.get(0);
        return new NearestStoreResponse(
                storeId,
                productId,
                qty,
                best.store_id(),
                best.store_id().equals(storeId),
                hasDistance ? "distance" : "stock_fallback",
                sorted);
    }

    @GetMapping("/{storeId}/restock-suggestions")
    public RestockSuggestionsResponse restockSuggestions(
            @PathVariable String storeId,
            @RequestParam(name = "window_minutes", defaultValue = "60") int windowMinutes,
            @RequestParam(name = "target_hours", defaultValue = "4") double targetHours) {
        if (windowMinutes < 1 || windowMinutes > 1440) {
            throw new DomainException(HttpStatus.BAD_REQUEST, "window_minutes must be between 1 and 1440");
        }
        if (targetHours <= 0 || targetHours > 168) {
            throw new DomainException(HttpStatus.BAD_REQUEST, "target_hours must be in (0, 168]");
        }
        Instant windowStart = Instant.now().minus(windowMinutes, ChronoUnit.MINUTES);
        double windowHours = windowMinutes / 60.0;
        List<RestockSuggestion> items = jdbc.query("""
                SELECT c.product_id, c.stock, c.reserved, c.sold, c.available,
                       COALESCE(o.recent_units, 0) AS recent_units
                FROM catalog_products c
                LEFT JOIN (
                    SELECT product_id, SUM(quantity) AS recent_units
                    FROM orders
                    WHERE store_id = ? AND status = 'CONFIRMED' AND updated_at >= ?
                    GROUP BY product_id
                ) o ON o.product_id = c.product_id
                WHERE c.store_id = ?
                ORDER BY c.available ASC, c.product_id ASC
                """, (rs, rowNum) -> {
            long available = rs.getLong("available");
            long recentUnits = rs.getLong("recent_units");
            double velocityPerHour = recentUnits / windowHours;
            Double stockoutHours = velocityPerHour > 0
                    ? Math.round((available / velocityPerHour) * 100.0) / 100.0
                    : null;
            long targetUnits = velocityPerHour > 0 ? (long) Math.ceil(velocityPerHour * targetHours) : 0L;
            long suggestedQty = Math.max(0L, targetUnits - available);
            String urgency;
            if (velocityPerHour == 0) {
                urgency = "NO_DEMAND";
            } else if (stockoutHours != null && stockoutHours <= 1.0) {
                urgency = "CRITICAL";
            } else if (suggestedQty > 0) {
                urgency = "WARNING";
            } else {
                urgency = "HEALTHY";
            }
            return new RestockSuggestion(
                    rs.getString("product_id"),
                    rs.getLong("stock"),
                    rs.getLong("reserved"),
                    rs.getLong("sold"),
                    available,
                    recentUnits,
                    Math.round(velocityPerHour * 100.0) / 100.0,
                    stockoutHours,
                    suggestedQty,
                    urgency);
        }, storeId, Timestamp.from(windowStart), storeId);
        return new RestockSuggestionsResponse(storeId, windowMinutes, targetHours, items);
    }

    static double haversineKm(double lat1, double lon1, double lat2, double lon2) {
        double earthRadiusKm = 6371.0;
        double dLat = Math.toRadians(lat2 - lat1);
        double dLon = Math.toRadians(lon2 - lon1);
        double a = Math.sin(dLat / 2) * Math.sin(dLat / 2)
                + Math.cos(Math.toRadians(lat1)) * Math.cos(Math.toRadians(lat2))
                * Math.sin(dLon / 2) * Math.sin(dLon / 2);
        return earthRadiusKm * 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a));
    }

    public record ProductView(
            String store_id, String product_id, long stock, long reserved,
            long sold, long available, String updated_at) {
    }

    public record NearestCandidate(
            String store_id, String store_name, long available, Double distance_km) {
    }

    public record NearestStoreResponse(
            String requested_store_id, String product_id, long qty,
            String fulfilled_by_store_id, boolean in_requested_store,
            String ranking_mode, List<NearestCandidate> candidates) {
    }

    public record RestockSuggestion(
            String product_id, long stock, long reserved, long sold, long available,
            long units_sold_in_window, double velocity_per_hour,
            Double estimated_stockout_hours, long suggested_restock_qty, String urgency) {
    }

    public record RestockSuggestionsResponse(
            String store_id, int window_minutes, double target_hours,
            List<RestockSuggestion> suggestions) {
    }
}
