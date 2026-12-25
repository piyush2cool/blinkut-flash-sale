package com.blinkut;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.yaml.snakeyaml.Yaml;

class ConfigurationContractTest {
    private final Yaml yaml = new Yaml();
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    void composeDefinesRequiredServiceBoundariesAndInfrastructure() throws IOException {
        Map<?, ?> document = yaml.load(Files.readString(Path.of("compose.yaml")));
        Map<?, ?> services = (Map<?, ?>) document.get("services");

        assertTrue(services.keySet().containsAll(java.util.Set.of(
                "api-gateway", "inventory-service", "checkout-service", "catalog-service",
                "notification-worker", "payment-provider", "redpanda", "postgres", "redis", "ops-mcp")));
        String composeText = Files.readString(Path.of("compose.yaml"));
        assertTrue(composeText.contains("blinkut.events.v1.dlq"));
        assertTrue(composeText.contains("\"rpk\", \"cluster\", \"health\""));
        assertFalse(composeText.contains("\"health\", \"--brokers\""));
        assertTrue(composeText.contains("topic describe blinkut.events.v1"));
        assertFalse(composeText.contains("--if-not-exists"));
    }

    @Test
    void openApiDocumentsTheEvaluatorContract() throws IOException {
        Map<?, ?> document = yaml.load(Files.readString(Path.of("docs/openapi.yaml")));
        Map<?, ?> paths = (Map<?, ?>) document.get("paths");

        assertTrue(paths.containsKey("/api/eval/setup"));
        assertTrue(paths.containsKey("/api/cart/reserve"));
        assertTrue(paths.containsKey("/api/checkout"));
        assertTrue(paths.containsKey("/api/payments/webhook"));
        assertTrue(paths.containsKey("/api/orders/{id}"));
        assertTrue(paths.containsKey("/api/stores/{storeId}/products/{productId}/nearest"));
        assertTrue(paths.containsKey("/api/stores/{storeId}/restock-suggestions"));
    }

    @Test
    void eventAndDashboardJsonDocumentsAreValid() throws IOException {
        assertTrue(objectMapper.readTree(Files.readString(Path.of("docs/events.schema.json")))
                .path("oneOf").isArray());
        assertTrue(objectMapper.readTree(Files.readString(Path.of("observability/dashboard.json")))
                .path("panels").isArray());
    }

    @Test
    void helmChartAndEvaluationScriptsExist() throws IOException {
        assertTrue(Files.isRegularFile(Path.of("charts/blinkut-flash-sale/Chart.yaml")));
        assertTrue(Files.isRegularFile(Path.of("charts/blinkut-flash-sale/values.yaml")));
        assertTrue(Files.isRegularFile(Path.of("charts/blinkut-flash-sale/templates/config.yaml")));
        assertTrue(Files.isRegularFile(Path.of("charts/blinkut-flash-sale/templates/workloads.yaml")));
        assertTrue(Files.isRegularFile(Path.of("evaluation/chaos_test.sh")));
        assertTrue(Files.isRegularFile(Path.of("evaluation/replay_dlq.sh")));
        assertTrue(Files.readString(Path.of("charts/blinkut-flash-sale/Chart.yaml")).contains("name: blinkut-flash-sale"));
    }
}
