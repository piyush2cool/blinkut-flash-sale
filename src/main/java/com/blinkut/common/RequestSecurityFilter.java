package com.blinkut.common;

import java.io.IOException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

@Component
public class RequestSecurityFilter extends OncePerRequestFilter {
    private final TokenService tokenService;
    private final String serviceToken;

    public RequestSecurityFilter(
            TokenService tokenService,
            @Value("${app.service-token}") String serviceToken) {
        this.tokenService = tokenService;
        this.serviceToken = serviceToken;
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        String path = request.getRequestURI();
        if (path.startsWith("/actuator/") || path.equals("/api/eval/setup")
                || path.startsWith("/api/eval/summary/") || path.equals("/api/payments/webhook")) {
            chain.doFilter(request, response);
            return;
        }
        if (path.startsWith("/internal/")) {
            String supplied = request.getHeader("X-Service-Token");
            if (supplied == null || !TokenService.constantTimeEquals(serviceToken, supplied)) {
                response.sendError(HttpStatus.UNAUTHORIZED.value(), "service authentication required");
                return;
            }
            chain.doFilter(request, response);
            return;
        }
        if (path.equals("/mcp")) {
            String supplied = request.getHeader("X-Service-Token");
            if (supplied == null || !TokenService.constantTimeEquals(serviceToken, supplied)) {
                response.sendError(HttpStatus.UNAUTHORIZED.value(), "MCP service authentication required");
                return;
            }
        }
        if (path.startsWith("/api/")) {
            String authorization = request.getHeader("Authorization");
            String userId = authorization != null && authorization.startsWith("Bearer ")
                    ? tokenService.verify(authorization.substring(7))
                    : null;
            if (userId == null) {
                response.sendError(HttpStatus.UNAUTHORIZED.value(), "valid bearer token required");
                return;
            }
            request.setAttribute("userId", userId);
        }
        chain.doFilter(request, response);
    }
}
