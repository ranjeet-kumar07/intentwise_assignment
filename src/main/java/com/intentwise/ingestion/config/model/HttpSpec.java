package com.intentwise.ingestion.config.model;

import java.util.List;

/**
 * Per-source transport policy: how patient to be, how hard to retry, how fast to go.
 *
 * <p>These are per-source rather than global because they are properties of the upstream, not of
 * this service. GitHub allows 60 requests/hour unauthenticated; PokéAPI asks for courtesy but sets
 * no hard limit. One global setting would either hammer the strict source or crawl the lenient one.
 *
 * @param connectTimeoutMs  TCP connect timeout
 * @param readTimeoutMs     total response timeout for a single request
 * @param maxRetries        retry attempts after the initial try
 * @param initialBackoffMs  first backoff delay; doubles each attempt
 * @param maxBackoffMs      ceiling on the backoff delay
 * @param requestsPerSecond client-side rate limit; {@code 0} disables throttling
 * @param retryableStatuses HTTP statuses treated as transient
 * @param userAgent         identifies this client to the upstream — several public APIs require it
 */
public record HttpSpec(
        Integer connectTimeoutMs,
        Integer readTimeoutMs,
        Integer maxRetries,
        Long initialBackoffMs,
        Long maxBackoffMs,
        Double requestsPerSecond,
        List<Integer> retryableStatuses,
        String userAgent) {

    /** 429 plus the 5xx family that indicates an upstream hiccup rather than a bad request. */
    public static final List<Integer> DEFAULT_RETRYABLE_STATUSES = List.of(408, 425, 429, 500, 502, 503, 504);

    public static final HttpSpec DEFAULTS = new HttpSpec(null, null, null, null, null, null, null, null);

    public HttpSpec {
        connectTimeoutMs = orDefault(connectTimeoutMs, 5_000);
        readTimeoutMs = orDefault(readTimeoutMs, 30_000);
        maxRetries = orDefault(maxRetries, 4);
        initialBackoffMs = initialBackoffMs == null || initialBackoffMs < 0 ? 500L : initialBackoffMs;
        maxBackoffMs = maxBackoffMs == null || maxBackoffMs < 0 ? 20_000L : maxBackoffMs;
        requestsPerSecond = requestsPerSecond == null || requestsPerSecond < 0 ? 5.0 : requestsPerSecond;
        retryableStatuses = retryableStatuses == null || retryableStatuses.isEmpty()
                ? DEFAULT_RETRYABLE_STATUSES
                : List.copyOf(retryableStatuses);
        userAgent = userAgent == null || userAgent.isBlank()
                ? "intentwise-generic-ingestion/1.0 (+https://github.com/intentwise)"
                : userAgent;
    }

    private static Integer orDefault(Integer value, int fallback) {
        return value == null || value <= 0 ? fallback : value;
    }
}
