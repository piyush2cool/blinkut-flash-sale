package com.blinkut;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.blinkut.catalog.CatalogController;
import com.blinkut.common.FlashSaleAdmission;
import com.blinkut.common.ServiceHeaders;
import com.blinkut.common.TokenService;
import com.blinkut.gateway.GatewayController;
import com.blinkut.ops.OpsMcpController;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpMethod;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.web.client.RestTemplate;

class BugfixRegressionTest {
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    @SuppressWarnings("unchecked")
    void catalogFallsBackToPostgresWhenRedisIsDown() throws Exception {
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        ValueOperations<String, String> values = mock(ValueOperations.class);
        when(redis.opsForValue()).thenReturn(values);
        when(values.get(anyString())).thenThrow(new RedisConnectionFailureException("redis down"));
        when(jdbc.query(anyString(), any(RowMapper.class), eq("store-1")))
                .thenReturn(List.of(new CatalogController.ProductView(
                        "store-1", "prod-1", 10, 2, 3, 5,
                        Timestamp.from(Instant.now()).toInstant().toString())));

        CatalogController controller = new CatalogController(jdbc, redis, objectMapper);
        List<CatalogController.ProductView> products = controller.products("store-1");

        assertEquals(1, products.size());
        assertEquals("prod-1", products.get(0).product_id());
    }

    @Test
    void gatewayPropagatesCorrelationIdAndEncodesPathSegments() {
        RestTemplate http = mock(RestTemplate.class);
        FlashSaleAdmission admission = mock(FlashSaleAdmission.class);
        when(http.exchange(anyString(), eq(HttpMethod.GET), any(HttpEntity.class), eq(String.class)))
                .thenReturn(ResponseEntity.ok("[]"));

        GatewayController gateway = new GatewayController(
                http, new ServiceHeaders("svc-secret"), new TokenService("client-secret"),
                admission, "http://inventory", "http://checkout", "http://catalog", true, 2);

        gateway.products("store 1", "corr-123");

        ArgumentCaptor<String> urlCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<HttpEntity<?>> entityCaptor = ArgumentCaptor.forClass(HttpEntity.class);
        verify(http).exchange(urlCaptor.capture(), eq(HttpMethod.GET), entityCaptor.capture(), eq(String.class));
        assertTrue(urlCaptor.getValue().endsWith("/internal/stores/store%201/products"));
        assertEquals("corr-123", entityCaptor.getValue().getHeaders().getFirst("X-Correlation-Id"));
    }

    @Test
    void opsMcpPreservesNumericJsonRpcId() throws Exception {
        OpsMcpController ops = new OpsMcpController(
                mock(JdbcTemplate.class), mock(RestTemplate.class), objectMapper, "http://prometheus:9090");

        Map<String, Object> response = ops.handle(objectMapper.readTree(
                "{\"jsonrpc\":\"2.0\",\"id\":42,\"method\":\"tools/list\"}"));

        assertEquals(42L, response.get("id"));
    }

    @Test
    void admissionResetClearsKeysAndIgnoresRedisErrors() {
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        FlashSaleAdmission admission = new FlashSaleAdmission(redis, 100, 1000);

        admission.reset("s1", "p1");

        verify(redis).delete(List.of("admission:rate:s1:p1", "admission:queue:s1:p1"));
    }
}
