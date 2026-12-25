package com.blinkut.checkout;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "app.role", havingValue = "checkout")
public class CheckoutTimeoutJob {
    private final CheckoutService checkout;

    public CheckoutTimeoutJob(CheckoutService checkout) {
        this.checkout = checkout;
    }

    @Scheduled(fixedDelay = 1000)
    public void cancelExpiredOrders() {
        checkout.cancelTimedOutOrders();
    }
}
