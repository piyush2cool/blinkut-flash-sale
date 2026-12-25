package com.blinkut.gateway;

import com.blinkut.common.CorrelationIdFilter;
import com.blinkut.common.DomainException;
import com.blinkut.common.FlashSaleAdmission;
import com.blinkut.common.ServiceHeaders;
import com.blinkut.common.TokenService;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Semaphore;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.HttpStatusCodeException;
import org.springframework.web.client.RestTemplate;
import org.springframework.web.util.UriUtils;

@RestController
@RequestMapping("/api")
@ConditionalOnProperty(name = "app.role", havingValue = "gateway")
public class GatewayController {
    private final RestTemplate http;
    private final ServiceHeaders serviceHeaders;
    private final TokenService tokenService;
    private final FlashSaleAdmission admission;
    private final String inventoryUrl;
    private final String checkoutUrl;
    private final String catalogUrl;
    private final boolean evalEnabled;
    private final Semaphore writeBulkhead;

    public GatewayController(
            RestTemplate http,
            ServiceHeaders serviceHeaders,
            TokenService tokenService,
            FlashSaleAdmission admission,
            @Value("${app.inventory-url}") String inventoryUrl,
            @Value("${app.checkout-url}") String checkoutUrl,
            @Value("${app.catalog-url}") String catalogUrl,
            @Value("${app.eval-enabled}") boolean evalEnabled,
            @Value("${app.write-max-inflight:150}") int writeMaxInflight) {
        this.http = http;
        this.serviceHeaders = serviceHeaders;
        this.tokenService = tokenService;
        this.admission = admission;
        this.inventoryUrl = inventoryUrl;
        this.checkoutUrl = checkoutUrl;
        this.catalogUrl = catalogUrl;
        this.evalEnabled = evalEnabled;
        if (writeMaxInflight <= 0) {
            throw new IllegalArgumentException("write-max-inflight must be positive");
        }
        this.writeBulkhead = new Semaphore(writeMaxInflight);
    }

    @PostMapping("/eval/setup")
    public ResponseEntity<?> setup(@RequestBody SetupRequest request,
            @RequestAttribute(value = CorrelationIdFilter.CORRELATION_ID_ATTRIBUTE, required = false)
            String correlationId) {
        requireEvalEnabled();
        if (request.store_id() == null || request.store_id().isBlank()
                || request.product_id() == null || request.product_id().isBlank()
                || request.stock() < 0 || request.users() < 1 || request.users() > 10000) {
            throw new DomainException(HttpStatus.BAD_REQUEST,
                    "store_id, product_id, non-negative stock, and users between 1 and 10000 are required");
        }
        relay(HttpMethod.POST, inventoryUrl + "/internal/eval/setup",
                Map.of("store_id", request.store_id(), "product_id", request.product_id(),
                        "stock", request.stock()),
                serviceHeaders.create(resolveCorrelationId(correlationId)), String.class);
        admission.reset(request.store_id(), request.product_id());
        List<Map<String, String>> users = new ArrayList<>();
        for (int index = 1; index <= request.users(); index++) {
            String id = "user-" + index;
            users.add(Map.of("id", id, "token", tokenService.issue(id)));
        }
        return ResponseEntity.ok(Map.of("users", users));
    }

    @GetMapping("/eval/summary/{storeId}/{productId}")
    public ResponseEntity<?> summary(@PathVariable String storeId, @PathVariable String productId,
            @RequestAttribute(value = CorrelationIdFilter.CORRELATION_ID_ATTRIBUTE, required = false)
            String correlationId) {
        requireEvalEnabled();
        String url = inventoryUrl + "/internal/eval/summary/"
                + encodeSegment(storeId) + "/" + encodeSegment(productId);
        return relay(HttpMethod.GET, url, null,
                serviceHeaders.create(resolveCorrelationId(correlationId)), String.class);
    }

    @GetMapping("/stores/{storeId}/products")
    public ResponseEntity<String> products(
            @PathVariable String storeId,
            @RequestAttribute(value = CorrelationIdFilter.CORRELATION_ID_ATTRIBUTE, required = false)
            String correlationId) {
        String url = catalogUrl + "/internal/stores/" + encodeSegment(storeId) + "/products";
        return relay(HttpMethod.GET, url, null,
                serviceHeaders.create(resolveCorrelationId(correlationId)), String.class);
    }

    @GetMapping("/stores/{storeId}/products/{productId}/nearest")
    public ResponseEntity<String> nearestStore(
            @PathVariable String storeId,
            @PathVariable String productId,
            @RequestParam(defaultValue = "1") long qty,
            @RequestAttribute(value = CorrelationIdFilter.CORRELATION_ID_ATTRIBUTE, required = false)
            String correlationId) {
        String url = catalogUrl + "/internal/stores/" + encodeSegment(storeId)
                + "/products/" + encodeSegment(productId) + "/nearest?qty=" + qty;
        return relay(HttpMethod.GET, url, null,
                serviceHeaders.create(resolveCorrelationId(correlationId)), String.class);
    }

    @GetMapping("/stores/{storeId}/restock-suggestions")
    public ResponseEntity<String> restockSuggestions(
            @PathVariable String storeId,
            @RequestParam(name = "window_minutes", defaultValue = "60") int windowMinutes,
            @RequestParam(name = "target_hours", defaultValue = "4") double targetHours,
            @RequestAttribute(value = CorrelationIdFilter.CORRELATION_ID_ATTRIBUTE, required = false)
            String correlationId) {
        String url = catalogUrl + "/internal/stores/" + encodeSegment(storeId)
                + "/restock-suggestions?window_minutes=" + windowMinutes + "&target_hours=" + targetHours;
        return relay(HttpMethod.GET, url, null,
                serviceHeaders.create(resolveCorrelationId(correlationId)), String.class);
    }

    @PostMapping("/cart/reserve")
    public ResponseEntity<String> reserve(
            @RequestBody ReserveRequest request,
            @RequestAttribute("userId") String userId,
            @RequestAttribute(value = CorrelationIdFilter.CORRELATION_ID_ATTRIBUTE, required = false)
            String correlationId) {
        if (request.store_id() == null || request.store_id().isBlank()
                || request.product_id() == null || request.product_id().isBlank() || request.qty() <= 0) {
            throw new DomainException(HttpStatus.BAD_REQUEST,
                    "store_id, product_id, and positive qty are required");
        }
        admission.admit(request.store_id(), request.product_id(), userId);
        return relayWithBulkhead(HttpMethod.POST, inventoryUrl + "/internal/reservations", request,
                serviceHeaders.create(resolveCorrelationId(correlationId), userId), String.class);
    }

    @PostMapping("/checkout")
    public ResponseEntity<String> checkout(
            @RequestBody CheckoutRequest request,
            @RequestAttribute("userId") String userId,
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey,
            @RequestAttribute(value = CorrelationIdFilter.CORRELATION_ID_ATTRIBUTE, required = false)
            String correlationId) {
        HttpHeaders headers = serviceHeaders.create(resolveCorrelationId(correlationId), userId);
        if (idempotencyKey != null) {
            headers.set("Idempotency-Key", idempotencyKey);
        }
        return relayWithBulkhead(HttpMethod.POST, checkoutUrl + "/internal/checkout", request, headers, String.class);
    }

    @PostMapping("/payments/webhook")
    public ResponseEntity<String> webhook(
            @RequestBody String rawBody,
            @RequestHeader(value = "X-Signature", required = false) String signature,
            @RequestAttribute(value = CorrelationIdFilter.CORRELATION_ID_ATTRIBUTE, required = false)
            String correlationId) {
        HttpHeaders headers = serviceHeaders.create(resolveCorrelationId(correlationId));
        headers.setContentType(MediaType.APPLICATION_JSON);
        if (signature != null) {
            headers.set("X-Signature", signature);
        }
        return relayWithBulkhead(HttpMethod.POST, checkoutUrl + "/internal/payment-webhook", rawBody, headers, String.class);
    }

    @GetMapping("/orders/{id}")
    public ResponseEntity<String> order(
            @PathVariable String id,
            @RequestAttribute("userId") String userId,
            @RequestAttribute(value = CorrelationIdFilter.CORRELATION_ID_ATTRIBUTE, required = false)
            String correlationId) {
        String url = checkoutUrl + "/internal/orders/" + encodeSegment(id);
        return relayWithBulkhead(HttpMethod.GET, url, null,
                serviceHeaders.create(resolveCorrelationId(correlationId), userId), String.class);
    }

    private <T> ResponseEntity<T> relayWithBulkhead(
            HttpMethod method, String url, Object body, HttpHeaders headers, Class<T> responseType) {
        if (!writeBulkhead.tryAcquire()) {
            throw new DomainException(HttpStatus.TOO_MANY_REQUESTS,
                    "gateway downstream capacity is saturated; retry shortly");
        }
        try {
            return relay(method, url, body, headers, responseType);
        } finally {
            writeBulkhead.release();
        }
    }

    private <T> ResponseEntity<T> relay(
            HttpMethod method, String url, Object body, HttpHeaders headers, Class<T> responseType) {
        try {
            return http.exchange(url, method, new HttpEntity<>(body, headers), responseType);
        } catch (HttpStatusCodeException exception) {
            HttpHeaders responseHeaders = new HttpHeaders();
            MediaType contentType = exception.getResponseHeaders() == null
                    ? MediaType.APPLICATION_JSON
                    : exception.getResponseHeaders().getContentType();
            if (contentType != null) {
                responseHeaders.setContentType(contentType);
            }
            if (exception.getResponseHeaders() != null
                    && exception.getResponseHeaders().containsKey("Retry-After")) {
                responseHeaders.set("Retry-After", exception.getResponseHeaders().getFirst("Retry-After"));
            }
            return ResponseEntity.status(exception.getStatusCode()).headers(responseHeaders)
                    .body(responseType.cast(exception.getResponseBodyAsString()));
        }
    }

    private static String encodeSegment(String value) {
        return UriUtils.encodePathSegment(value, StandardCharsets.UTF_8);
    }

    private static String resolveCorrelationId(String correlationId) {
        return correlationId == null || correlationId.isBlank() ? "none" : correlationId;
    }

    private void requireEvalEnabled() {
        if (!evalEnabled) {
            throw new DomainException(HttpStatus.NOT_FOUND, "evaluation hooks are disabled");
        }
    }

    public record SetupRequest(String store_id, String product_id, long stock, int users) {
    }

    public record ReserveRequest(String store_id, String product_id, long qty) {
    }

    public record CheckoutRequest(String reservation_id) {
    }
}
