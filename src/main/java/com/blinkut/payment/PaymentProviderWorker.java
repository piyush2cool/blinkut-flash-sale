package com.blinkut.payment;

import com.blinkut.common.TokenService;
import com.blinkut.payment.PaymentJobQueue.PaymentJob;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.core.task.TaskExecutor;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpStatusCodeException;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestTemplate;

@Component
@ConditionalOnProperty(name = "app.role", havingValue = "payment")
public class PaymentProviderWorker {
    private static final Logger log = LoggerFactory.getLogger(PaymentProviderWorker.class);
    private final ObjectMapper objectMapper;
    private final RestTemplate http;
    private final PaymentJobQueue jobs;
    private final TaskExecutor executor;
    private final String gatewayUrl;
    private final String secret;
    private final long delayMillis;
    private final double failureRate;

    public PaymentProviderWorker(
            ObjectMapper objectMapper,
            RestTemplate http,
            PaymentJobQueue jobs,
            @Qualifier("paymentExecutor") TaskExecutor executor,
            @Value("${app.gateway-url}") String gatewayUrl,
            @Value("${app.payment-webhook-secret}") String secret,
            @Value("${app.payment-delay-ms}") long delayMillis,
            @Value("${app.payment-failure-rate}") double failureRate) {
        this.objectMapper = objectMapper;
        this.http = http;
        this.jobs = jobs;
        this.executor = executor;
        this.gatewayUrl = gatewayUrl;
        this.secret = secret;
        if (delayMillis < 0 || failureRate < 0 || failureRate > 1) {
            throw new IllegalArgumentException(
                    "payment delay must be non-negative and failure rate must be in [0,1]");
        }
        this.delayMillis = delayMillis;
        this.failureRate = failureRate;
    }

    @KafkaListener(topics = "${app.event-topic}", groupId = "blinkut-mock-payment-v1")
    public void handleOrderCreated(String rawEvent) throws Exception {
        JsonNode event = objectMapper.readTree(rawEvent);
        if (!event.path("event_type").asText().equals("OrderCreated")) {
            return;
        }
        JsonNode payload = event.path("payload");
        UUID orderId = UUID.fromString(payload.path("order_id").asText());
        UUID sourceEventId = UUID.fromString(event.path("event_id").asText());
        double stableRoll = Math.floorMod(orderId.hashCode(), 10000) / 10000.0;
        String outcome = stableRoll < failureRate ? "FAILED" : "PAID";
        UUID webhookEventId = UUID.nameUUIDFromBytes(
                ("mock-payment:" + orderId + ":" + outcome).getBytes(StandardCharsets.UTF_8));
        jobs.enqueue(orderId, sourceEventId, webhookEventId, outcome,
                event.path("correlation_id").asText("none"), delayMillis);
    }

    @Scheduled(fixedDelay = 20)
    public void dispatchDuePayments() {
        for (PaymentJob job : jobs.claimDue(500)) {
            executor.execute(() -> deliver(job));
        }
    }

    private void deliver(PaymentJob job) {
        try {
            String body = objectMapper.writeValueAsString(Map.of(
                    "event_id", job.webhookEventId(),
                    "order_id", job.orderId(),
                    "status", job.outcome()));
            long timestamp = Instant.now().getEpochSecond();
            String signature = "t=" + timestamp + ",v1="
                    + TokenService.hmac(secret, timestamp + "." + body);
            HttpHeaders headers = new HttpHeaders();
            headers.setContentType(MediaType.APPLICATION_JSON);
            headers.set("X-Signature", signature);
            headers.set("X-Correlation-Id", job.correlationId());
            http.postForEntity(gatewayUrl + "/api/payments/webhook",
                    new HttpEntity<>(body, headers), String.class);
            jobs.complete(job.orderId());
            log.info("mock_payment_callback_delivered order_id={} outcome={} attempt={} correlation_id={}",
                    job.orderId(), job.outcome(), job.attempts(), job.correlationId());
        } catch (HttpStatusCodeException exception) {
            if (exception.getStatusCode().is5xxServerError()
                    || exception.getStatusCode().value() == 429) {
                jobs.retry(job.orderId(), job.attempts(), exception.getClass().getSimpleName());
                log.warn("mock_payment_callback_retry order_id={} status={} attempt={}",
                        job.orderId(), exception.getStatusCode().value(), job.attempts());
            } else {
                jobs.dead(job.orderId(), "HTTP_" + exception.getStatusCode().value());
                log.error("mock_payment_callback_dead order_id={} status={}",
                        job.orderId(), exception.getStatusCode().value());
            }
        } catch (ResourceAccessException exception) {
            jobs.retry(job.orderId(), job.attempts(), exception.getClass().getSimpleName());
            log.warn("mock_payment_callback_retry order_id={} exception_type={} attempt={}",
                    job.orderId(), exception.getClass().getSimpleName(), job.attempts());
        } catch (com.fasterxml.jackson.core.JsonProcessingException exception) {
            jobs.dead(job.orderId(), "PAYLOAD_SERIALIZATION");
            log.error("mock_payment_payload_serialization_failed order_id={}", job.orderId(), exception);
        }
    }
}
