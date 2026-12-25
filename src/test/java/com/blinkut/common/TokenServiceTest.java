package com.blinkut.common;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.junit.jupiter.api.Test;

class TokenServiceTest {
    @Test
    void issuesAndVerifiesSignedUserTokens() {
        TokenService tokens = new TokenService("test-secret");
        String token = tokens.issue("user-42");

        assertEquals("user-42", tokens.verify(token));
        assertNull(tokens.verify(token + "x"));
        assertNull(tokens.verify("not-a-token"));
    }

    @Test
    void signsExactWebhookBodyAndTimestamp() {
        String first = TokenService.hmac("replace-with-a-local-webhook-signing-secret", "100.{\"status\":\"PAID\"}");
        String changedBody = TokenService.hmac("replace-with-a-local-webhook-signing-secret", "100.{\"status\":\"FAILED\"}");
        String changedTimestamp = TokenService.hmac("replace-with-a-local-webhook-signing-secret", "101.{\"status\":\"PAID\"}");

        assertEquals(64, first.length());
        assertNotEquals(first, changedBody);
        assertNotEquals(first, changedTimestamp);
    }
}
