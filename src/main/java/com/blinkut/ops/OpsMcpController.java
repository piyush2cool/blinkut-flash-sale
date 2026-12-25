package com.blinkut.ops;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.RestClientException;
import org.springframework.web.client.RestTemplate;
import org.springframework.web.util.UriComponentsBuilder;

@RestController
@ConditionalOnProperty(name = "app.role", havingValue = "ops")
public class OpsMcpController {
    private final JdbcTemplate jdbc;
    private final RestTemplate http;
    private final ObjectMapper objectMapper;
    private final String prometheusUrl;

    public OpsMcpController(
            JdbcTemplate jdbc,
            RestTemplate http,
            ObjectMapper objectMapper,
            @Value("${app.prometheus-url:http://prometheus:9090}") String prometheusUrl) {
        this.jdbc = jdbc;
        this.http = http;
        this.objectMapper = objectMapper;
        this.prometheusUrl = prometheusUrl;
    }

    @PostMapping("/mcp")
    public Map<String, Object> handle(@RequestBody JsonNode request) {
        Object id = extractId(request.get("id"));
        String method = request.path("method").asText();
        return switch (method) {
            case "initialize" -> success(id, Map.of(
                    "protocolVersion", "2024-11-05",
                    "capabilities", Map.of("tools", Map.of()),
                    "serverInfo", Map.of("name", "blinkut-ops-copilot", "version", "1.0.0")));
            case "notifications/initialized" -> Map.of();
            case "tools/list" -> success(id, Map.of("tools", List.of(Map.of(
                    "name", "analyze_checkout_spike",
                    "description", "Correlate checkout incident logs with Prometheus RED metrics for a requested time window.",
                    "inputSchema", Map.of(
                            "type", "object",
                            "properties", Map.of(
                                    "at", Map.of("type", "string", "description", "ISO-8601 time, for example 2026-12-24T20:03:00Z"),
                                    "lookback_minutes", Map.of("type", "integer", "minimum", 1, "maximum", 60)),
                            "required", List.of("at"))))));
            case "tools/call" -> callTool(id, request.path("params"));
            default -> Map.of("jsonrpc", "2.0", "id", id,
                    "error", Map.of("code", -32601, "message", "method not found"));
        };
    }

    private Map<String, Object> callTool(Object id, JsonNode params) {
        if (!params.path("name").asText().equals("analyze_checkout_spike")) {
            return Map.of("jsonrpc", "2.0", "id", id,
                    "error", Map.of("code", -32602, "message", "unknown tool"));
        }
        JsonNode arguments = params.path("arguments");
        Instant end;
        try {
            end = Instant.parse(arguments.path("at").asText());
        } catch (java.time.format.DateTimeParseException exception) {
            return Map.of("jsonrpc", "2.0", "id", id,
                    "error", Map.of("code", -32602, "message", "at must be an ISO-8601 timestamp"));
        }
        int lookback = Math.max(1, Math.min(60, arguments.path("lookback_minutes").asInt(10)));
        Instant start = end.minus(lookback, ChronoUnit.MINUTES);
        List<Map<String, Object>> incidents = jdbc.queryForList("""
                SELECT service_role, route, status_code, exception_type, correlation_id, occurred_at
                FROM ops_incidents
                WHERE occurred_at >= ? AND occurred_at <= ?
                  AND (route ILIKE '%checkout%' OR service_role = 'checkout' OR status_code >= 500)
                ORDER BY occurred_at DESC
                LIMIT 200
                """, start, end);
        Map<String, Object> metrics = queryMetrics(start, end, lookback);
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("window_start", start.toString());
        result.put("window_end", end.toString());
        result.put("incident_count", incidents.size());
        result.put("incidents", incidents);
        result.put("prometheus", metrics);
        result.put("answer", summarize(incidents, metrics, start, end));
        return success(id, Map.of("content", List.of(Map.of(
                "type", "text",
                "text", writeJson(result))), "isError", false));
    }

    private Map<String, Object> queryMetrics(Instant start, Instant end, int lookbackMinutes) {
        String window = lookbackMinutes + "m";
        Map<String, Object> queries = new LinkedHashMap<>();
        queries.put("errors_5xx", runPromQuery(
                "sum by (status, uri) (increase(http_server_requests_seconds_count"
                        + "{uri=~\".*(checkout|orders|reserve).*\",status=~\"5..\"}[" + window + "]))",
                start, end));
        queries.put("throttled_429", runPromQuery(
                "sum by (uri) (increase(http_server_requests_seconds_count"
                        + "{uri=~\".*(checkout|reserve).*\",status=\"429\"}[" + window + "]))",
                start, end));
        queries.put("latency_p95_seconds", runPromQuery(
                "histogram_quantile(0.95, sum by (le, uri) (rate(http_server_requests_seconds_bucket"
                        + "{uri=~\".*(checkout|orders|reserve).*\"}[" + window + "])))",
                start, end));
        boolean anySuccess = queries.values().stream()
                .anyMatch(value -> value instanceof Map<?, ?> map && "success".equals(map.get("status")));
        queries.put("status", anySuccess ? "success" : "unavailable");
        return queries;
    }

    private Map<String, Object> runPromQuery(String query, Instant start, Instant end) {
        String url = UriComponentsBuilder.fromUriString(prometheusUrl + "/api/v1/query")
                .queryParam("query", query)
                .queryParam("time", end.getEpochSecond())
                .build().encode().toUriString();
        try {
            Map<String, Object> response = http.exchange(
                    url, org.springframework.http.HttpMethod.GET, null,
                    new ParameterizedTypeReference<Map<String, Object>>() {}).getBody();
            return response == null
                    ? Map.of("status", "unavailable", "reason", "empty Prometheus response")
                    : response;
        } catch (RestClientException exception) {
            return Map.of("status", "unavailable", "reason", exception.getClass().getSimpleName(),
                    "window_start", start.toString());
        }
    }

    private static Object extractId(JsonNode idNode) {
        if (idNode == null || idNode.isNull()) {
            return null;
        }
        if (idNode.isIntegralNumber()) {
            return idNode.asLong();
        }
        return idNode.asText();
    }

    private String summarize(
            List<Map<String, Object>> incidents, Map<String, Object> metrics, Instant start, Instant end) {
        if (incidents.isEmpty()) {
            return "No matching checkout error incidents were recorded from "
                    + start + " through " + end + ". Metrics status: "
                    + metrics.getOrDefault("status", "received") + ".";
        }
        Map<String, Long> causes = new LinkedHashMap<>();
        for (Map<String, Object> incident : incidents) {
            String signature = incident.get("status_code") + " "
                    + incident.get("service_role") + " "
                    + incident.get("exception_type");
            causes.merge(signature, 1L, Long::sum);
        }
        List<String> topCauses = new ArrayList<>();
        causes.entrySet().stream().sorted(Map.Entry.<String, Long>comparingByValue().reversed())
                .limit(3).forEach(entry -> topCauses.add(entry.getKey() + " (" + entry.getValue() + ")"));
        return "Found " + incidents.size() + " matching incidents from " + start + " through " + end
                + ". Most common recorded signatures: " + String.join(", ", topCauses)
                + ". Prometheus metrics status: " + metrics.getOrDefault("status", "received")
                + ". This is a correlation summary, not proof of causation.";
    }

    private String writeJson(Object value) {
        try {
            return objectMapper.writeValueAsString(value);
        } catch (java.io.IOException exception) {
            throw new IllegalStateException("Could not serialize MCP response", exception);
        }
    }

    private Map<String, Object> success(Object id, Object result) {
        return Map.of("jsonrpc", "2.0", "id", id == null ? "" : id, "result", result);
    }
}
