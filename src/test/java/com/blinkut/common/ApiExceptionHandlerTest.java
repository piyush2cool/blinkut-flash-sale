package com.blinkut.common;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.HttpRequestMethodNotSupportedException;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

class ApiExceptionHandlerTest {
    @Test
    void mapsMalformedInputTo400WithoutRecordingIncident() {
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        ApiExceptionHandler handler = new ApiExceptionHandler(jdbc, "gateway");

        ResponseEntity<Map<String, String>> response =
                handler.handleBadRequest(mock(MethodArgumentTypeMismatchException.class));

        assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
        verify(jdbc, never()).update(anyString(), any(), any(), any(), any(), any());
    }

    @Test
    void mapsUnsupportedMethodTo405WithoutRecordingIncident() {
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        ApiExceptionHandler handler = new ApiExceptionHandler(jdbc, "gateway");

        ResponseEntity<Map<String, String>> response =
                handler.handleMethodNotAllowed(new HttpRequestMethodNotSupportedException("DELETE"));

        assertEquals(HttpStatus.METHOD_NOT_ALLOWED, response.getStatusCode());
        verify(jdbc, never()).update(anyString(), any(), any(), any(), any(), any());
    }

    @Test
    void addsRetryAfterOn429() {
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        ApiExceptionHandler handler = new ApiExceptionHandler(jdbc, "gateway");

        ResponseEntity<Map<String, String>> response =
                handler.handleDomain(new DomainException(HttpStatus.TOO_MANY_REQUESTS, "shed"));

        assertEquals(HttpStatus.TOO_MANY_REQUESTS, response.getStatusCode());
        assertEquals("1", response.getHeaders().getFirst("Retry-After"));
    }
}
