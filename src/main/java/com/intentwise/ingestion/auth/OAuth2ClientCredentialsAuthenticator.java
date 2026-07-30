package com.intentwise.ingestion.auth;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.intentwise.ingestion.config.model.HttpSpec;
import com.intentwise.ingestion.http.FetchRequest;
import com.intentwise.ingestion.http.FetchResponse;
import com.intentwise.ingestion.http.HttpFetcher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * OAuth2 client-credentials grant: exchanges a client id and secret for a bearer token, caches it,
 * and refreshes it before it expires.
 *
 * <p>This is the shape the commercial APIs behind this exercise actually use — Amazon Advertising,
 * Walmart Marketplace and most ads platforms all issue short-lived tokens this way — so leaving it
 * out would mean the design only covers the easy public-API cases.
 *
 * <p>The cached token is refreshed at 90% of its stated lifetime rather than at expiry. A token
 * that expires while a 400-page run is halfway through would otherwise fail the run on a 401, and
 * clock skew between this service and the authorisation server makes exact-expiry refresh a
 * coin flip.
 *
 * <p>Instances are per-source and shared across that source's concurrent runs; {@code refresh()} is
 * synchronised so a token is fetched once rather than once per waiting thread.
 */
public class OAuth2ClientCredentialsAuthenticator implements Authenticator {

    private static final Logger log = LoggerFactory.getLogger(OAuth2ClientCredentialsAuthenticator.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** Refresh once 90% of the lifetime has elapsed. */
    private static final double REFRESH_AT = 0.9;
    /** Assumed lifetime when the authorisation server omits expires_in. */
    private static final Duration DEFAULT_LIFETIME = Duration.ofMinutes(30);

    private final HttpFetcher fetcher;
    private final HttpSpec httpSpec;
    private final String sourceName;
    private final String tokenUrl;
    private final String clientId;
    private final String clientSecret;
    private final String scope;
    private final Map<String, String> extraParams;

    private volatile String cachedToken;
    private volatile Instant refreshAfter = Instant.EPOCH;

    public OAuth2ClientCredentialsAuthenticator(HttpFetcher fetcher,
                                                HttpSpec httpSpec,
                                                String sourceName,
                                                String tokenUrl,
                                                String clientId,
                                                String clientSecret,
                                                String scope,
                                                Map<String, String> extraParams) {
        this.fetcher = fetcher;
        this.httpSpec = httpSpec;
        this.sourceName = sourceName;
        this.tokenUrl = tokenUrl;
        this.clientId = clientId;
        this.clientSecret = clientSecret;
        this.scope = scope;
        this.extraParams = extraParams == null ? Map.of() : Map.copyOf(extraParams);
    }

    @Override
    public FetchRequest apply(FetchRequest request) {
        return request.withHeader("Authorization", "Bearer " + token(), true);
    }

    private String token() {
        String current = cachedToken;
        if (current != null && Instant.now().isBefore(refreshAfter)) {
            return current;
        }
        return refresh();
    }

    private synchronized String refresh() {
        // Another thread may have refreshed while this one waited on the monitor.
        if (cachedToken != null && Instant.now().isBefore(refreshAfter)) {
            return cachedToken;
        }
        Map<String, String> form = new LinkedHashMap<>();
        form.put("grant_type", "client_credentials");
        form.put("client_id", clientId);
        form.put("client_secret", clientSecret);
        if (scope != null && !scope.isBlank()) {
            form.put("scope", scope);
        }
        form.putAll(extraParams);

        FetchRequest tokenRequest = new FetchRequest(
                "POST",
                URI.create(tokenUrl),
                Map.of("Content-Type", "application/x-www-form-urlencoded",
                        "Accept", "application/json"),
                encodeForm(form),
                java.util.Set.of("Authorization"));

        FetchResponse response = fetcher.fetch(tokenRequest, httpSpec, sourceName + "#token");

        try {
            JsonNode body = MAPPER.readTree(response.body());
            JsonNode accessToken = body.get("access_token");
            if (accessToken == null || accessToken.asText().isBlank()) {
                throw new AuthenticationException(
                        "Token endpoint %s returned no access_token: %s"
                                .formatted(tokenUrl, response.bodyExcerpt(200)));
            }
            long expiresIn = body.path("expires_in").asLong(DEFAULT_LIFETIME.toSeconds());
            cachedToken = accessToken.asText();
            refreshAfter = Instant.now().plusSeconds(Math.max(1, (long) (expiresIn * REFRESH_AT)));
            log.info("[{}] obtained OAuth2 token, refreshing in {}s", sourceName, (long) (expiresIn * REFRESH_AT));
            return cachedToken;
        } catch (AuthenticationException e) {
            throw e;
        } catch (Exception e) {
            throw new AuthenticationException(
                    "Could not parse token response from %s: %s".formatted(tokenUrl, e.getMessage()), e);
        }
    }

    private static String encodeForm(Map<String, String> form) {
        StringBuilder sb = new StringBuilder();
        form.forEach((k, v) -> {
            if (!sb.isEmpty()) {
                sb.append('&');
            }
            sb.append(URLEncoder.encode(k, StandardCharsets.UTF_8))
                    .append('=')
                    .append(URLEncoder.encode(v == null ? "" : v, StandardCharsets.UTF_8));
        });
        return sb.toString();
    }

    /** Thrown when credentials cannot be exchanged for a usable token. */
    public static class AuthenticationException extends RuntimeException {
        public AuthenticationException(String message) {
            super(message);
        }

        public AuthenticationException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
