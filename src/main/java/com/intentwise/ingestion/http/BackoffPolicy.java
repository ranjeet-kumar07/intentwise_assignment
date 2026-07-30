package com.intentwise.ingestion.http;

import java.time.Duration;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Optional;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Decides how long to wait before retrying a failed request.
 *
 * <p>Two rules, in order of precedence:
 *
 * <ol>
 *   <li><b>Obey the server.</b> A {@code Retry-After} header — in either the delta-seconds or the
 *       HTTP-date form of RFC 9110 — is authoritative. Backing off less than the upstream asked for
 *       is how a client gets blocked.
 *   <li><b>Otherwise, exponential backoff with full jitter.</b> The delay is drawn uniformly from
 *       {@code [0, min(cap, base * 2^attempt))}. Jitter matters more than it looks: without it,
 *       several sources that fail against the same upstream at the same moment retry in lockstep
 *       forever, and a recovering API is hit by a synchronised thundering herd.
 * </ol>
 */
public final class BackoffPolicy {

    /** Never sleep longer than this on a server hint; a Retry-After of an hour should fail the run, not hang it. */
    static final Duration MAX_SERVER_HINT = Duration.ofMinutes(5);

    private final long baseMillis;
    private final long capMillis;

    public BackoffPolicy(long baseMillis, long capMillis) {
        this.baseMillis = Math.max(1, baseMillis);
        this.capMillis = Math.max(this.baseMillis, capMillis);
    }

    /**
     * @param attempt  zero-based index of the attempt that just failed
     * @param response the failed response, if the failure was an HTTP status rather than an IO error
     * @return how long to sleep before the next attempt
     */
    public Duration delayFor(int attempt, FetchResponse response) {
        if (response != null) {
            Optional<Duration> hint = serverHint(response);
            if (hint.isPresent()) {
                Duration capped = hint.get().compareTo(MAX_SERVER_HINT) > 0 ? MAX_SERVER_HINT : hint.get();
                return capped.isNegative() ? Duration.ZERO : capped;
            }
        }
        return Duration.ofMillis(jitteredExponential(attempt));
    }

    long jitteredExponential(int attempt) {
        // Shift on a long and clamp before multiplying, so a large attempt count cannot overflow.
        long exponential = attempt >= 32 ? capMillis : baseMillis << Math.min(attempt, 31);
        long ceiling = Math.min(capMillis, Math.max(baseMillis, exponential));
        return ThreadLocalRandom.current().nextLong(ceiling) + 1;
    }

    /**
     * Reads a server-provided wait hint.
     *
     * <p>Checks {@code Retry-After} first, then GitHub's convention of {@code X-RateLimit-Reset} as
     * an epoch second, which is what that API returns instead of Retry-After when a core quota is
     * exhausted.
     */
    static Optional<Duration> serverHint(FetchResponse response) {
        Optional<String> retryAfter = response.header("retry-after");
        if (retryAfter.isPresent()) {
            Optional<Duration> parsed = parseRetryAfter(retryAfter.get());
            if (parsed.isPresent()) {
                return parsed;
            }
        }
        boolean exhausted = response.headerAsLong("x-ratelimit-remaining").map(r -> r <= 0).orElse(false);
        if (exhausted) {
            return response.headerAsLong("x-ratelimit-reset")
                    .map(reset -> Duration.between(Instant.now(), Instant.ofEpochSecond(reset)))
                    .filter(d -> !d.isNegative());
        }
        return Optional.empty();
    }

    private static Optional<Duration> parseRetryAfter(String value) {
        String trimmed = value.trim();
        try {
            return Optional.of(Duration.ofSeconds(Long.parseLong(trimmed)));
        } catch (NumberFormatException ignored) {
            // Fall through to the HTTP-date form.
        }
        try {
            ZonedDateTime when = ZonedDateTime.parse(trimmed, DateTimeFormatter.RFC_1123_DATE_TIME);
            Duration delta = Duration.between(Instant.now(), when.toInstant());
            return Optional.of(delta.isNegative() ? Duration.ZERO : delta);
        } catch (Exception ignored) {
            return Optional.empty();
        }
    }
}
