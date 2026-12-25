package com.blinkut.payment;

import java.util.Map;
import java.util.UUID;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/internal/payment-jobs")
@ConditionalOnProperty(name = "app.role", havingValue = "payment")
public class PaymentJobAdminController {
    private final PaymentJobQueue jobs;

    public PaymentJobAdminController(PaymentJobQueue jobs) {
        this.jobs = jobs;
    }

    @PostMapping("/{orderId}/replay")
    public Map<String, String> replay(@PathVariable UUID orderId) {
        if (!jobs.replay(orderId)) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "dead payment job not found");
        }
        return Map.of("status", "replayed");
    }
}
