package com.intentwise.ingestion.http;

import java.net.URI;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * One outbound HTTP call, fully resolved: absolute URI, final headers, credentials already applied.
 *
 * @param method    HTTP method
 * @param uri       absolute URI including query string
 * @param headers   request headers
 * @param body      request body, or null for GET/HEAD
 * @param sensitive names of query parameters and headers that carry credentials. Populated by the
 *                  authenticator rather than guessed from a deny-list of likely-secret names, so
 *                  redaction stays correct for a source whose key parameter is called something
 *                  unexpected — and so ordinary parameters like {@code page} stay readable in logs.
 */
public record FetchRequest(
        String method,
        URI uri,
        Map<String, String> headers,
        String body,
        Set<String> sensitive) {

    public FetchRequest {
        headers = headers == null ? Map.of() : Map.copyOf(headers);
        sensitive = sensitive == null ? Set.of() : Set.copyOf(sensitive);
    }

    public static FetchRequest get(URI uri, Map<String, String> headers) {
        return new FetchRequest("GET", uri, headers, null, Set.of());
    }

    public FetchRequest withHeader(String name, String value, boolean isSensitive) {
        Map<String, String> merged = new LinkedHashMap<>(headers);
        merged.put(name, value);
        return new FetchRequest(method, uri, merged, body, isSensitive ? plusSensitive(name) : sensitive);
    }

    public FetchRequest withUri(URI newUri) {
        return new FetchRequest(method, newUri, headers, body, sensitive);
    }

    /** Marks a query parameter as credential-bearing so it is masked in logs. */
    public FetchRequest markSensitive(String name) {
        return new FetchRequest(method, uri, headers, body, plusSensitive(name));
    }

    private Set<String> plusSensitive(String name) {
        Set<String> merged = new LinkedHashSet<>(sensitive);
        merged.add(name.toLowerCase(Locale.ROOT));
        return merged;
    }

    private boolean isSensitive(String name) {
        return sensitive.contains(name.toLowerCase(Locale.ROOT));
    }

    /**
     * The URI with credential-bearing query values masked — safe to log, still useful for
     * debugging because pagination parameters remain visible.
     */
    public String redactedUri() {
        String query = uri.getRawQuery();
        if (query == null || query.isEmpty() || sensitive.isEmpty()) {
            return uri.toString();
        }
        StringBuilder masked = new StringBuilder();
        for (String pair : query.split("&")) {
            if (!masked.isEmpty()) {
                masked.append('&');
            }
            int eq = pair.indexOf('=');
            String key = eq < 0 ? pair : pair.substring(0, eq);
            masked.append(isSensitive(key) ? key + "=***" : pair);
        }
        return uri.getScheme() + "://" + uri.getAuthority() + uri.getRawPath() + "?" + masked;
    }

    /** Headers with credential values masked. */
    public Map<String, String> redactedHeaders() {
        Map<String, String> out = new LinkedHashMap<>();
        headers.forEach((k, v) -> out.put(k, isSensitive(k) ? "***" : v));
        return out;
    }
}
