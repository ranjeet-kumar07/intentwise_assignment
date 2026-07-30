package com.intentwise.ingestion.http;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class BackoffPolicyTest {

    private final BackoffPolicy policy = new BackoffPolicy(100, 10_000);

    private FetchResponse responseWith(Map<String, List<String>> headers) {
        return new FetchResponse(429, headers, "", 0, 1, 1);
    }

    @Test
    @DisplayName("Retry-After in delta-seconds overrides our own backoff")
    void retryAfterSeconds() {
        Duration delay = policy.delayFor(0, responseWith(Map.of("Retry-After", List.of("7"))));
        assertThat(delay).isEqualTo(Duration.ofSeconds(7));
    }

    @Test
    @DisplayName("Retry-After as an HTTP-date is honoured")
    void retryAfterHttpDate() {
        String httpDate = DateTimeFormatter.RFC_1123_DATE_TIME.format(
                ZonedDateTime.now(ZoneOffset.UTC).plusSeconds(30));

        Duration delay = policy.delayFor(0, responseWith(Map.of("Retry-After", List.of(httpDate))));

        // Allow slack for clock granularity between constructing the date and parsing it.
        assertThat(delay).isBetween(Duration.ofSeconds(25), Duration.ofSeconds(31));
    }

    @Test
    @DisplayName("an absurd server hint is capped rather than parking a thread for an hour")
    void capsExcessiveHint() {
        Duration delay = policy.delayFor(0, responseWith(Map.of("Retry-After", List.of("86400"))));
        assertThat(delay).isEqualTo(BackoffPolicy.MAX_SERVER_HINT);
    }

    @Test
    @DisplayName("GitHub's X-RateLimit-Reset is used when Retry-After is absent and the quota is spent")
    void githubRateLimitReset() {
        long resetAt = Instant.now().plusSeconds(45).getEpochSecond();
        Duration delay = policy.delayFor(0, responseWith(Map.of(
                "X-RateLimit-Remaining", List.of("0"),
                "X-RateLimit-Reset", List.of(String.valueOf(resetAt)))));

        assertThat(delay).isBetween(Duration.ofSeconds(40), Duration.ofSeconds(46));
    }

    @Test
    @DisplayName("X-RateLimit-Reset is ignored while quota remains — it is a reset time, not a wait")
    void ignoresResetWhenQuotaRemains() {
        long resetAt = Instant.now().plusSeconds(3000).getEpochSecond();
        Duration delay = policy.delayFor(0, responseWith(Map.of(
                "X-RateLimit-Remaining", List.of("57"),
                "X-RateLimit-Reset", List.of(String.valueOf(resetAt)))));

        // Falls back to jittered exponential, which is bounded by the cap.
        assertThat(delay).isLessThanOrEqualTo(Duration.ofMillis(10_000));
    }

    @Test
    @DisplayName("backoff grows exponentially and stays within the cap")
    void exponentialGrowthBoundedByCap() {
        for (int attempt = 0; attempt < 20; attempt++) {
            long delay = policy.jitteredExponential(attempt);
            assertThat(delay).isPositive().isLessThanOrEqualTo(10_000);
        }
        // Later attempts can draw a larger value; the ceiling is what grows.
        long lateMax = 0;
        for (int i = 0; i < 200; i++) {
            lateMax = Math.max(lateMax, policy.jitteredExponential(8));
        }
        assertThat(lateMax).isGreaterThan(100);
    }

    @Test
    @DisplayName("full jitter produces spread, so parallel clients do not retry in lockstep")
    void jitterProducesSpread() {
        // Without jitter every caller retrying after the same failure hits the recovering upstream
        // at the same instant, forever.
        long first = policy.jitteredExponential(6);
        boolean sawDifferent = false;
        for (int i = 0; i < 100 && !sawDifferent; i++) {
            sawDifferent = policy.jitteredExponential(6) != first;
        }
        assertThat(sawDifferent).isTrue();
    }

    @Test
    @DisplayName("a huge attempt count cannot overflow into a negative delay")
    void noOverflow() {
        assertThat(policy.jitteredExponential(1000)).isPositive().isLessThanOrEqualTo(10_000);
    }
}
