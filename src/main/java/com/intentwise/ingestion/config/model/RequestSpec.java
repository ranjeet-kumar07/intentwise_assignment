package com.intentwise.ingestion.config.model;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * The seed HTTP request for a source. Pagination derives every subsequent request from this one.
 *
 * @param baseUrl scheme + host, e.g. {@code https://api.github.com}
 * @param path    path component, e.g. {@code /repos/spring-projects/spring-boot/issues}
 * @param method  HTTP method; only read-shaped verbs are meaningful here
 * @param query   static query parameters applied to every page
 * @param headers static headers applied to every page
 */
public record RequestSpec(
        String baseUrl,
        String path,
        String method,
        Map<String, String> query,
        Map<String, String> headers) {

    public RequestSpec {
        method = method == null || method.isBlank() ? "GET" : method.trim().toUpperCase();
        query = query == null ? Map.of() : Map.copyOf(query);
        headers = headers == null ? Map.of() : Map.copyOf(headers);
        path = path == null ? "" : path;
    }

    /** Absolute URL of the first page, before pagination or auth parameters are applied. */
    public String seedUrl() {
        String base = baseUrl.endsWith("/") ? baseUrl.substring(0, baseUrl.length() - 1) : baseUrl;
        if (path.isEmpty()) {
            return base;
        }
        return base + (path.startsWith("/") ? path : "/" + path);
    }

    /** Mutable copy of the static query parameters, for the paginator to add to. */
    public Map<String, String> mutableQuery() {
        return new LinkedHashMap<>(query);
    }
}
