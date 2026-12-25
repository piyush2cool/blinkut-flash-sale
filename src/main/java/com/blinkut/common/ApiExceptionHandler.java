package com.blinkut.common;

import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.HttpRequestMethodNotSupportedException;
import org.springframework.web.bind.MissingRequestHeaderException;
import org.springframework.web.bind.MissingServletRequestParameterException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.servlet.resource.NoResourceFoundException;

@RestControllerAdvice
public class ApiExceptionHandler {
    private static final Logger log = LoggerFactory.getLogger(ApiExceptionHandler.class);
    private final JdbcTemplate jdbc;
    private final String serviceRole;

    public ApiExceptionHandler(
            JdbcTemplate jdbc,
            @Value("${app.role}") String serviceRole) {
        this.jdbc = jdbc;
        this.serviceRole = serviceRole;
    }

    @ExceptionHandler(DomainException.class)
    ResponseEntity<Map<String, String>> handleDomain(DomainException exception) {
        recordIfActionable(exception.status().value(), exception.getClass().getSimpleName());
        HttpHeaders headers = new HttpHeaders();
        if (exception.status().value() == 429) {
            headers.set("Retry-After", "1");
        }
        return ResponseEntity.status(exception.status()).headers(headers)
                .body(Map.of("error", exception.getMessage()));
    }

    @ExceptionHandler(ResponseStatusException.class)
    ResponseEntity<Map<String, String>> handleStatus(ResponseStatusException exception) {
        recordIfActionable(exception.getStatusCode().value(), exception.getClass().getSimpleName());
        return ResponseEntity.status(exception.getStatusCode())
                .body(Map.of("error", exception.getReason() == null ? "request failed" : exception.getReason()));
    }

    @ExceptionHandler({
        HttpMessageNotReadableException.class,
        MethodArgumentTypeMismatchException.class,
        MissingRequestHeaderException.class,
        MissingServletRequestParameterException.class
    })
    ResponseEntity<Map<String, String>> handleBadRequest(Exception exception) {
        return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                .body(Map.of("error", "invalid request"));
    }

    @ExceptionHandler(HttpRequestMethodNotSupportedException.class)
    ResponseEntity<Map<String, String>> handleMethodNotAllowed(HttpRequestMethodNotSupportedException exception) {
        return ResponseEntity.status(HttpStatus.METHOD_NOT_ALLOWED)
                .body(Map.of("error", "method not allowed"));
    }

    @ExceptionHandler(NoResourceFoundException.class)
    ResponseEntity<Map<String, String>> handleNotFound(NoResourceFoundException exception) {
        return ResponseEntity.status(HttpStatus.NOT_FOUND)
                .body(Map.of("error", "not found"));
    }

    @ExceptionHandler(Exception.class)
    ResponseEntity<Map<String, String>> handleUnexpected(Exception exception) {
        log.error("Unhandled request failure", exception);
        recordIfActionable(500, exception.getClass().getSimpleName());
        return ResponseEntity.internalServerError().body(Map.of("error", "internal server error"));
    }

    private void recordIfActionable(int statusCode, String exceptionType) {
        if (statusCode < 500 && statusCode != 429) {
            return;
        }
        String route = org.slf4j.MDC.get("httpMethod") + " " + org.slf4j.MDC.get("httpPath");
        String correlationId = org.slf4j.MDC.get("correlationId");
        log.warn("request_failure service={} route={} status={} exception_type={} correlation_id={}",
                serviceRole, route, statusCode, exceptionType, correlationId);
        try {
            jdbc.update("""
                    INSERT INTO ops_incidents
                        (service_role, route, status_code, exception_type, correlation_id)
                    VALUES (?, ?, ?, ?, ?)
                    """, serviceRole, route, statusCode, exceptionType,
                    correlationId == null ? "none" : correlationId);
        } catch (DataAccessException exception) {
            log.error("Could not persist ops incident status={} type={}", statusCode, exceptionType, exception);
        }
    }
}
