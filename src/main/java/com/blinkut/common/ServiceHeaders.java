package com.blinkut.common;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpHeaders;
import org.springframework.stereotype.Component;

@Component
public class ServiceHeaders {
    private final String token;

    public ServiceHeaders(@Value("${app.service-token}") String token) {
        this.token = token;
    }

    public HttpHeaders create(String correlationId) {
        HttpHeaders headers = new HttpHeaders();
        headers.set("X-Service-Token", token);
        headers.set("X-Correlation-Id", correlationId);
        return headers;
    }

    public HttpHeaders create(String correlationId, String userId) {
        HttpHeaders headers = create(correlationId);
        headers.set("X-User-Id", userId);
        return headers;
    }
}
