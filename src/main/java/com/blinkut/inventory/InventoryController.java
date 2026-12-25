package com.blinkut.inventory;

import com.blinkut.inventory.InventoryService.Reservation;
import java.util.Map;
import java.util.UUID;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/internal")
@ConditionalOnProperty(name = "app.role", havingValue = "inventory")
public class InventoryController {
    private final InventoryService inventory;

    public InventoryController(InventoryService inventory) {
        this.inventory = inventory;
    }

    @PostMapping("/eval/setup")
    public Map<String, String> seed(@RequestBody SeedRequest request) {
        inventory.seed(request.store_id(), request.product_id(), request.stock());
        return Map.of("status", "seeded");
    }

    @GetMapping("/eval/summary/{storeId}/{productId}")
    public Map<String, Object> summary(
            @PathVariable String storeId, @PathVariable String productId) {
        return inventory.summary(storeId, productId);
    }

    @PostMapping("/reservations")
    public Map<String, String> reserve(
            @RequestBody ReserveRequest request,
            @RequestHeader("X-User-Id") String userId) {
        Reservation reservation = inventory.reserve(
                request.store_id(), request.product_id(), request.qty(), userId);
        return Map.of("reservation_id", reservation.id().toString());
    }

    @GetMapping("/reservations/{id}")
    public Reservation get(@PathVariable UUID id) {
        return inventory.get(id);
    }

    @PostMapping("/reservations/{id}/confirm")
    public Reservation confirm(@PathVariable UUID id) {
        return inventory.confirm(id);
    }

    @PostMapping("/reservations/{id}/release")
    public Reservation release(@PathVariable UUID id) {
        return inventory.release(id);
    }

    public record SeedRequest(String store_id, String product_id, long stock) {
    }

    public record ReserveRequest(String store_id, String product_id, long qty) {
    }
}
