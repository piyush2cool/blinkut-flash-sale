package com.blinkut.checkout;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.blinkut.common.DomainException;
import com.blinkut.common.OutboxAppender;
import com.blinkut.common.ServiceHeaders;
import com.blinkut.inventory.InventoryService.Reservation;
import java.sql.ResultSet;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.ArrayList;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.web.client.RestTemplate;
import org.springframework.http.ResponseEntity;

class CheckoutServiceIdempotencyTest {
    private final JdbcTemplate jdbc = mock(JdbcTemplate.class);
    private final RestTemplate http = mock(RestTemplate.class);
    private final OutboxAppender outbox = mock(OutboxAppender.class);

    @Test
    void identicalRetryReturnsOriginalOrder() throws Exception {
        UUID reservationId = UUID.randomUUID();
        UUID orderId = UUID.randomUUID();
        mockExistingOrder(orderId, reservationId);
        CheckoutService service = service();

        CheckoutService.OrderView first = service.createOrder(reservationId, "key-1", "user-1", "corr");

        assertEquals(orderId, first.id());
        assertEquals("PENDING_PAYMENT", first.status());
        verifyNoInteractions(http);
    }

    @Test
    void conflictingPayloadReturns409() throws Exception {
        UUID originalReservationId = UUID.randomUUID();
        mockExistingOrder(UUID.randomUUID(), originalReservationId);
        CheckoutService service = service();

        DomainException error = assertThrows(DomainException.class,
                () -> service.createOrder(UUID.randomUUID(), "key-1", "user-1", "corr"));

        assertEquals(HttpStatus.CONFLICT, error.status());
        verifyNoInteractions(http);
    }

    @Test
    void concurrentIdenticalRequestsCreateOneOrder() throws Exception {
        UUID reservationId = UUID.randomUUID();
        UUID[] createdOrderId = new UUID[1];
        Reservation reservation = new Reservation(reservationId, "store", "product", "user-1",
                1, "RESERVED", Instant.now().plusSeconds(60));
        when(http.exchange(anyString(), eq(HttpMethod.GET), any(HttpEntity.class), eq(Reservation.class)))
                .thenReturn(new ResponseEntity<>(reservation, HttpStatus.OK));
        when(jdbc.query(anyString(), ArgumentMatchers.<RowMapper<?>>any(), any(Object[].class)))
                .thenAnswer(invocation -> {
                    if (createdOrderId[0] == null) {
                        return List.of();
                    }
                    ResultSet rs = mock(ResultSet.class);
                    when(rs.getObject("id", UUID.class)).thenReturn(createdOrderId[0]);
                    when(rs.getObject("reservation_id", UUID.class)).thenReturn(reservationId);
                    when(rs.getString("status")).thenReturn("PENDING_PAYMENT");
                    when(rs.getString("cancel_reason")).thenReturn(null);
                    RowMapper<?> mapper = invocation.getArgument(1);
                    @SuppressWarnings("unchecked")
                    List<?> result = List.of(((RowMapper<Object>) mapper).mapRow(rs, 0));
                    return result;
                });
        when(jdbc.update(anyString(), any(Object[].class))).thenAnswer(invocation -> {
            synchronized (createdOrderId) {
                if (createdOrderId[0] != null) {
                    return 0;
                }
                createdOrderId[0] = (UUID) invocation.getArgument(1);
                return 1;
            }
        });
        CheckoutService service = service();

        ExecutorService executor = Executors.newFixedThreadPool(8);
        List<Future<CheckoutService.OrderView>> futures = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            futures.add(executor.submit(() ->
                    service.createOrder(reservationId, "key-concurrent", "user-1", "corr")));
        }

        UUID singleOrderId = null;
        for (Future<CheckoutService.OrderView> future : futures) {
            CheckoutService.OrderView view = future.get();
            if (singleOrderId == null) {
                singleOrderId = view.id();
            }
            assertEquals(singleOrderId, view.id());
        }
        executor.shutdown();
        assertEquals(createdOrderId[0], singleOrderId);
    }

    private void mockExistingOrder(UUID orderId, UUID reservationId) throws Exception {
        ResultSet rs = mock(ResultSet.class);
        when(rs.getObject("id", UUID.class)).thenReturn(orderId);
        when(rs.getObject("reservation_id", UUID.class)).thenReturn(reservationId);
        when(rs.getString("status")).thenReturn("PENDING_PAYMENT");
        when(rs.getString("cancel_reason")).thenReturn(null);
        when(jdbc.query(anyString(), ArgumentMatchers.<RowMapper<?>>any(), any(Object[].class)))
                .thenAnswer(invocation -> {
                    RowMapper<?> mapper = invocation.getArgument(1);
                    @SuppressWarnings("unchecked")
                    List<?> result = List.of(((RowMapper<Object>) mapper).mapRow(rs, 0));
                    return result;
                });
    }

    private CheckoutService service() {
        return new CheckoutService(jdbc, http,
                new ServiceHeaders("http://gateway"), outbox,
                mock(com.blinkut.checkout.PaymentWebhookVerifier.class),
                "http://inventory", 600);
    }
}
