package com.intentwise.ingestion.util;

import java.io.UnsupportedEncodingException;
import java.net.URI;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * URL manipulation for paginators and authenticators.
 *
 * <p>These operate on the <em>raw</em> query string and re-encode explicitly. Going through
 * {@code URI}'s multi-argument constructor instead would double-encode values that arrive already
 * encoded — which is exactly what happens with the opaque, base64-ish cursor tokens that APIs like
 * GitHub put in their {@code Link} headers, and it corrupts them silently: the request still
 * succeeds, it just returns the wrong page.
 */
public final class Urls {

    private Urls() {
    }

    /** Adds a query parameter, replacing any existing occurrence of the same name. */
    public static URI withQueryParam(URI uri, String name, String value) {
        return withQueryParams(uri, Map.of(name, value));
    }

    /** Adds or replaces several query parameters, preserving the order of those already present. */
    public static URI withQueryParams(URI uri, Map<String, String> params) {
        if (params == null || params.isEmpty()) {
            return uri;
        }
        Map<String, String> merged = parseQuery(uri.getRawQuery());
        merged.putAll(params);
        return withQuery(uri, merged);
    }

    /** Removes a query parameter if present. */
    public static URI withoutQueryParam(URI uri, String name) {
        Map<String, String> merged = parseQuery(uri.getRawQuery());
        if (merged.remove(name) == null) {
            return uri;
        }
        return withQuery(uri, merged);
    }

    /** Reads a single query parameter's decoded value, or null. */
    public static String queryParam(URI uri, String name) {
        return parseQuery(uri.getRawQuery()).get(name);
    }

    /** Builds an absolute URI from a base URL and a map of query parameters. */
    public static URI build(String baseUrl, Map<String, String> query) {
        URI base = URI.create(baseUrl);
        return withQueryParams(base, query);
    }

    /**
     * Resolves a next-page link that may be absolute or relative.
     *
     * <p>Resolution is relative to the page the link came from, not to the source's configured base
     * URL, which matters when an API paginates across hosts — GitHub's {@code Link} headers, for
     * instance, point at {@code /repositories/{id}/issues} rather than the {@code /repos/{owner}/{repo}}
     * path the run started from.
     */
    public static URI resolveAgainst(URI current, String link) {
        String trimmed = link.trim();
        URI resolved = current.resolve(trimmed);
        if (resolved.getScheme() == null || resolved.getHost() == null) {
            throw new IllegalArgumentException("Cannot resolve next link '%s' against %s".formatted(link, current));
        }
        return resolved;
    }

    private static URI withQuery(URI uri, Map<String, String> params) {
        StringBuilder query = new StringBuilder();
        for (Map.Entry<String, String> entry : params.entrySet()) {
            if (!query.isEmpty()) {
                query.append('&');
            }
            query.append(encode(entry.getKey()));
            if (entry.getValue() != null) {
                query.append('=').append(encode(entry.getValue()));
            }
        }
        return rebuild(uri, query.toString());
    }

    private static URI rebuild(URI uri, String rawQuery) {
        StringBuilder sb = new StringBuilder();
        sb.append(uri.getScheme()).append("://").append(uri.getRawAuthority());
        String path = uri.getRawPath();
        sb.append(path == null || path.isEmpty() ? "/" : path);
        if (!rawQuery.isEmpty()) {
            sb.append('?').append(rawQuery);
        }
        if (uri.getRawFragment() != null) {
            sb.append('#').append(uri.getRawFragment());
        }
        return URI.create(sb.toString());
    }

    /** Parses a raw query string into decoded name/value pairs, keeping declaration order. */
    public static Map<String, String> parseQuery(String rawQuery) {
        Map<String, String> params = new LinkedHashMap<>();
        if (rawQuery == null || rawQuery.isEmpty()) {
            return params;
        }
        for (String pair : rawQuery.split("&")) {
            if (pair.isEmpty()) {
                continue;
            }
            int eq = pair.indexOf('=');
            if (eq < 0) {
                params.put(decode(pair), null);
            } else {
                params.put(decode(pair.substring(0, eq)), decode(pair.substring(eq + 1)));
            }
        }
        return params;
    }

    private static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8);
    }

    private static String decode(String value) {
        try {
            return URLDecoder.decode(value, StandardCharsets.UTF_8.name());
        } catch (UnsupportedEncodingException | IllegalArgumentException e) {
            return value;
        }
    }
}
