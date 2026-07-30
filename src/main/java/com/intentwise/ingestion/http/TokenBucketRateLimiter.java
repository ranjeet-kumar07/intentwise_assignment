package com.intentwise.ingestion.http;

/**
 * A token bucket that paces outbound requests to one source.
 *
 * <p>Client-side throttling exists so that this service is a well-behaved API consumer by default
 * rather than only after the upstream pushes back. Waiting for a 429 is a poor strategy: the
 * request is already spent, some APIs apply escalating penalties, and against a shared quota the
 * damage lands on whoever else is using the same key.
 *
 * <p>Capacity equals one second of permits, which allows a small burst after an idle period while
 * still holding the long-run average to {@code permitsPerSecond}.
 *
 * <p>Thread-safe: all state changes happen under the instance monitor, and the sleep happens
 * outside it so a waiting caller does not block others from reserving their own slot.
 */
public class TokenBucketRateLimiter {

    private final double permitsPerSecond;
    private final double capacity;
    private double available;
    private long lastRefillNanos;

    public TokenBucketRateLimiter(double permitsPerSecond) {
        if (permitsPerSecond <= 0) {
            throw new IllegalArgumentException("permitsPerSecond must be positive");
        }
        this.permitsPerSecond = permitsPerSecond;
        this.capacity = Math.max(1.0, permitsPerSecond);
        this.available = this.capacity;
        this.lastRefillNanos = System.nanoTime();
    }

    /**
     * Blocks until a permit is available.
     *
     * @return milliseconds spent waiting, for run metrics
     */
    public long acquire() throws InterruptedException {
        long waitNanos = reserve();
        if (waitNanos > 0) {
            Thread.sleep(waitNanos / 1_000_000L, (int) (waitNanos % 1_000_000L));
        }
        return waitNanos / 1_000_000L;
    }

    /**
     * Takes a permit, returning how long the caller must wait before using it.
     *
     * <p>Permits may go negative: the caller has effectively borrowed against future capacity and
     * pays for it by waiting. This keeps arrival order fair — callers wait in the order they
     * reserved, rather than the loser of a race spinning while later arrivals overtake it.
     */
    private synchronized long reserve() {
        long now = System.nanoTime();
        double elapsedSeconds = (now - lastRefillNanos) / 1_000_000_000.0;
        lastRefillNanos = now;
        available = Math.min(capacity, available + elapsedSeconds * permitsPerSecond);

        double deficit = 1.0 - available;
        available -= 1.0;
        if (deficit <= 0) {
            return 0L;
        }
        return (long) (deficit / permitsPerSecond * 1_000_000_000.0);
    }

    /**
     * Drops all buffered permits.
     *
     * <p>Called after the upstream signals exhaustion (a 429, or {@code X-RateLimit-Remaining: 0}),
     * so the burst allowance is not immediately spent again the moment the reset window opens.
     */
    public synchronized void drain() {
        available = 0;
        lastRefillNanos = System.nanoTime();
    }

    public double permitsPerSecond() {
        return permitsPerSecond;
    }
}
