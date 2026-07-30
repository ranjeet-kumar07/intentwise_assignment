package com.intentwise.ingestion.auth;

import com.intentwise.ingestion.http.FetchRequest;

/**
 * Sends {@code Authorization: Bearer <token>} for a static, pre-issued token.
 *
 * <p>A token that already carries its own scheme prefix is passed through unchanged, so a config
 * value of either {@code ghp_abc} or {@code Bearer ghp_abc} produces one correct header rather than
 * {@code Bearer Bearer ghp_abc}.
 */
public class BearerTokenAuthenticator implements Authenticator {

    private final String headerValue;

    public BearerTokenAuthenticator(String token) {
        String trimmed = token == null ? "" : token.trim();
        this.headerValue = hasScheme(trimmed) ? trimmed : "Bearer " + trimmed;
    }

    private static boolean hasScheme(String token) {
        String lower = token.toLowerCase(java.util.Locale.ROOT);
        return lower.startsWith("bearer ") || lower.startsWith("token ");
    }

    @Override
    public FetchRequest apply(FetchRequest request) {
        return request.withHeader("Authorization", headerValue, true);
    }
}
