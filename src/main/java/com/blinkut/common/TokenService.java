package com.blinkut.common;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.Base64;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class TokenService {
    private final String secret;

    public TokenService(@Value("${app.client-token-secret}") String secret) {
        this.secret = secret;
    }

    public String issue(String userId) {
        String payload = Base64.getUrlEncoder().withoutPadding().encodeToString(
                (userId + ":" + Instant.now().plusSeconds(86_400).getEpochSecond())
                        .getBytes(StandardCharsets.UTF_8));
        return payload + "." + hmac(secret, payload);
    }

    public String verify(String token) {
        String[] parts = token.split("\\.", -1);
        if (parts.length != 2 || !constantTimeEquals(hmac(secret, parts[0]), parts[1])) {
            return null;
        }
        try {
            String decoded = new String(Base64.getUrlDecoder().decode(parts[0]), StandardCharsets.UTF_8);
            int delimiter = decoded.lastIndexOf(':');
            if (delimiter < 1 || Long.parseLong(decoded.substring(delimiter + 1)) < Instant.now().getEpochSecond()) {
                return null;
            }
            return decoded.substring(0, delimiter);
        } catch (IllegalArgumentException exception) {
            return null;
        }
    }

    public static String hmac(String secret, String message) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            byte[] digest = mac.doFinal(message.getBytes(StandardCharsets.UTF_8));
            return java.util.HexFormat.of().formatHex(digest);
        } catch (java.security.GeneralSecurityException exception) {
            throw new IllegalStateException("HMAC-SHA256 is unavailable", exception);
        }
    }

    public static boolean constantTimeEquals(String expected, String actual) {
        return MessageDigest.isEqual(
                expected.getBytes(StandardCharsets.UTF_8),
                actual.getBytes(StandardCharsets.UTF_8));
    }
}
