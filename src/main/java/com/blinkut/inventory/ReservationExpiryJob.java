package com.blinkut.inventory;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "app.role", havingValue = "inventory")
public class ReservationExpiryJob {
    private final InventoryService inventory;

    public ReservationExpiryJob(InventoryService inventory) {
        this.inventory = inventory;
    }

    @Scheduled(fixedDelay = 1000)
    public void releaseExpired() {
        inventory.expireReservations();
    }
}
