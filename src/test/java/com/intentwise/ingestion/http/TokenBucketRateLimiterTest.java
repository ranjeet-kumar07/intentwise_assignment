package com.intentwise.ingestion.http;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class TokenBucketRateLimiterTest {

    @Test
    @DisplayName("the initial burst is not throttled")
    void initialBurstIsFree() throws Exception {
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(10);
        // Capacity is one second of permits, so the first 10 go straight through.
        for (int i = 0; i < 10; i++) {
            assertThat(limiter.acquire()).isLessThan(50);
        }
    }

    @Test
    @DisplayName("throttles once the burst allowance is spent")
    void throttlesAfterBurst() throws Exception {
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(5);
        for (int i = 0; i < 5; i++) {
            limiter.acquire();
        }
        long waited = limiter.acquire();
        // At 5/s the next permit is ~200ms away; allow slack for scheduler granularity.
        assertThat(waited).isGreaterThan(100);
    }

    @Test
    @DisplayName("holds the long-run rate under sustained load")
    void sustainedRate() throws Exception {
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(20);
        long start = System.nanoTime();
        for (int i = 0; i < 30; i++) {
            limiter.acquire();
        }
        long elapsedMs = (System.nanoTime() - start) / 1_000_000;
        // 30 permits at 20/s with a 20-permit burst: ~10 permits must be paid for, so ~500ms.
        assertThat(elapsedMs).isBetween(300L, 1200L);
    }

    @Test
    @DisplayName("drain() removes the burst allowance so a 429 is not immediately followed by another")
    void drainRemovesBurst() throws Exception {
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(5);
        limiter.drain();
        assertThat(limiter.acquire()).isGreaterThan(100);
    }

    @Test
    @DisplayName("concurrent callers together stay within the rate")
    void concurrentCallersShareTheBudget() throws Exception {
        // Two runs of the same source share one limiter; between them they must not exceed the
        // rate the config declares.
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(10);
        int threads = 4;
        int perThread = 10;
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch go = new CountDownLatch(1);
        AtomicInteger completed = new AtomicInteger();

        long start = System.nanoTime();
        for (int t = 0; t < threads; t++) {
            Thread thread = new Thread(() -> {
                ready.countDown();
                try {
                    go.await();
                    for (int i = 0; i < perThread; i++) {
                        limiter.acquire();
                        completed.incrementAndGet();
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            thread.start();
        }
        ready.await(5, TimeUnit.SECONDS);
        go.countDown();

        // 40 permits, 10 free as burst, 30 paid at 10/s => at least ~3s.
        while (completed.get() < threads * perThread) {
            Thread.sleep(20);
        }
        long elapsedMs = (System.nanoTime() - start) / 1_000_000;

        assertThat(completed.get()).isEqualTo(threads * perThread);
        assertThat(elapsedMs).isGreaterThan(2_000);
    }
}
