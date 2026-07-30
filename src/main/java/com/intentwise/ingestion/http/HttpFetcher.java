package com.intentwise.ingestion.http;

import com.intentwise.ingestion.config.model.HttpSpec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Executes a {@link FetchRequest} against a live API, applying the source's transport policy:
 * client-side rate limiting, timeouts, retry with backoff, and rate-limit awareness.
 *
 * <p>Rate limiters are keyed by source name and shared across concurrent runs of that source, so
 * two overlapping runs cannot together exceed the limit the config declares.
 *
 * <p><b>Retry safety.</b> Retries are only ever issued for methods that are idempotent by
 * definition. Ingestion is a read workload, so this costs nothing in practice, but replaying a
 * non-idempotent POST after a timeout — where the request may well have been applied upstream — is
 * a data-corruption bug, not a resilience feature.
 */
@Component
public class HttpFetcher {

    private static final Logger log = LoggerFactory.getLogger(HttpFetcher.class);

    /** Methods safe to replay after an ambiguous failure. */
    private static final java.util.Set<String> IDEMPOTENT = java.util.Set.of("GET", "HEAD", "OPTIONS");

    private static final int MAX_BODY_BYTES = 64 * 1024 * 1024;

    private final HttpClient client;
    private final Map<String, TokenBucketRateLimiter> limiters = new ConcurrentHashMap<>();

    public HttpFetcher() {
        this(HttpClient.newBuilder()
                .followRedirects(HttpClient.Redirect.NORMAL)
                .connectTimeout(Duration.ofSeconds(10))
                .build());
    }

    HttpFetcher(HttpClient client) {
        this.client = client;
    }

    /**
     * Performs the request, retrying transient failures.
     *
     * @param sourceName identifies the rate-limit bucket and appears in logs
     * @throws HttpFetchException when the request fails permanently or exhausts its retries
     */
    public FetchResponse fetch(FetchRequest request, HttpSpec spec, String sourceName) {
        BackoffPolicy backoff = new BackoffPolicy(spec.initialBackoffMs(), spec.maxBackoffMs());
        TokenBucketRateLimiter limiter = limiterFor(sourceName, spec);
        boolean canRetry = IDEMPOTENT.contains(request.method());
        int maxAttempts = canRetry ? spec.maxRetries() + 1 : 1;

        Exception lastError = null;
        FetchResponse lastResponse = null;

        for (int attempt = 0; attempt < maxAttempts; attempt++) {
            try {
                if (limiter != null) {
                    long waited = limiter.acquire();
                    if (waited > 50) {
                        log.debug("[{}] throttled {}ms before {}", sourceName, waited, request.redactedUri());
                    }
                }
                FetchResponse response = executeOnce(request, spec, attempt + 1);

                if (response.isSuccess()) {
                    warnIfQuotaLow(sourceName, response);
                    return response;
                }
                lastResponse = response;

                if (!spec.retryableStatuses().contains(response.status())) {
                    throw new HttpFetchException(
                            "%s %s returned %d (not retryable): %s".formatted(
                                    request.method(), request.redactedUri(), response.status(),
                                    response.bodyExcerpt(300)),
                            false, response.status(), attempt + 1, null);
                }
                if (response.status() == 429 || quotaExhausted(response)) {
                    // Stop spending the burst allowance while the upstream is refusing us.
                    if (limiter != null) {
                        limiter.drain();
                    }
                }
                if (attempt == maxAttempts - 1) {
                    break;
                }
                Duration delay = backoff.delayFor(attempt, response);
                log.warn("[{}] {} returned {} (attempt {}/{}), retrying in {}ms",
                        sourceName, request.redactedUri(), response.status(),
                        attempt + 1, maxAttempts, delay.toMillis());
                sleep(delay);

            } catch (HttpFetchException e) {
                throw e;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new HttpFetchException("Interrupted while fetching " + request.redactedUri(),
                        false, null, attempt + 1, e);
            } catch (IOException e) {
                lastError = e;
                if (attempt == maxAttempts - 1) {
                    break;
                }
                Duration delay = backoff.delayFor(attempt, null);
                log.warn("[{}] {} failed with {} (attempt {}/{}), retrying in {}ms",
                        sourceName, request.redactedUri(), describe(e), attempt + 1, maxAttempts, delay.toMillis());
                sleep(delay);
            }
        }

        if (lastResponse != null) {
            throw new HttpFetchException(
                    "%s %s still failing with %d after %d attempts: %s".formatted(
                            request.method(), request.redactedUri(), lastResponse.status(),
                            maxAttempts, lastResponse.bodyExcerpt(300)),
                    true, lastResponse.status(), maxAttempts, null);
        }
        throw new HttpFetchException(
                "%s %s failed after %d attempts: %s".formatted(
                        request.method(), request.redactedUri(), maxAttempts, describe(lastError)),
                true, null, maxAttempts, lastError);
    }

    private FetchResponse executeOnce(FetchRequest request, HttpSpec spec, int attemptNumber) throws IOException, InterruptedException {
        HttpRequest.Builder builder = HttpRequest.newBuilder()
                .uri(request.uri())
                // The JDK client has no separate read timeout; this bounds the whole exchange,
                // which is the guarantee an ingestion run actually needs.
                .timeout(Duration.ofMillis(spec.readTimeoutMs()))
                .header("User-Agent", spec.userAgent())
                .header("Accept-Encoding", "gzip");

        request.headers().forEach(builder::header);

        switch (request.method()) {
            case "GET" -> builder.GET();
            case "HEAD" -> builder.method("HEAD", HttpRequest.BodyPublishers.noBody());
            case "POST" -> builder.POST(request.body() == null
                    ? HttpRequest.BodyPublishers.noBody()
                    : HttpRequest.BodyPublishers.ofString(request.body()));
            default -> throw new IllegalArgumentException("Unsupported method " + request.method());
        }

        long start = System.nanoTime();
        HttpResponse<byte[]> response = client.send(builder.build(), HttpResponse.BodyHandlers.ofByteArray());
        long durationMs = (System.nanoTime() - start) / 1_000_000L;

        byte[] raw = response.body() == null ? new byte[0] : response.body();
        if (raw.length > MAX_BODY_BYTES) {
            throw new HttpFetchException(
                    "Response from %s is %d bytes, above the %d byte ceiling".formatted(
                            request.redactedUri(), raw.length, MAX_BODY_BYTES),
                    false, response.statusCode(), attemptNumber, null);
        }
        String body = ResponseBodies.decode(raw, response.headers().map());

        return new FetchResponse(response.statusCode(), response.headers().map(), body,
                raw.length, durationMs, attemptNumber);
    }

    private TokenBucketRateLimiter limiterFor(String sourceName, HttpSpec spec) {
        if (spec.requestsPerSecond() <= 0) {
            return null;
        }
        return limiters.compute(sourceName, (key, existing) ->
                existing != null && existing.permitsPerSecond() == spec.requestsPerSecond()
                        ? existing
                        : new TokenBucketRateLimiter(spec.requestsPerSecond()));
    }

    private boolean quotaExhausted(FetchResponse response) {
        return response.headerAsLong("x-ratelimit-remaining").map(r -> r <= 0).orElse(false);
    }

    /**
     * Surfaces an approaching quota wall while requests are still succeeding.
     *
     * <p>Without this, the first sign of trouble is a run that dies mid-pagination; with it, the
     * log says the budget is nearly gone several pages earlier.
     */
    private void warnIfQuotaLow(String sourceName, FetchResponse response) {
        response.headerAsLong("x-ratelimit-remaining").ifPresent(remaining -> {
            long limit = response.headerAsLong("x-ratelimit-limit").orElse(0L);
            if (remaining <= 5 || (limit > 0 && remaining * 10 <= limit)) {
                log.warn("[{}] upstream rate-limit budget low: {}/{} remaining", sourceName, remaining, limit);
            }
        });
    }

    private void sleep(Duration delay) {
        try {
            Thread.sleep(delay.toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new HttpFetchException("Interrupted during retry backoff", false, null, 0, e);
        }
    }

    private String describe(Exception e) {
        if (e == null) {
            return "unknown error";
        }
        if (e instanceof HttpTimeoutException || e instanceof InterruptedIOException) {
            return "timeout (" + e.getClass().getSimpleName() + ")";
        }
        return e.getClass().getSimpleName() + ": " + e.getMessage();
    }
}
