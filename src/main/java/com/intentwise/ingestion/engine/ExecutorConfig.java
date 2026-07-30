package com.intentwise.ingestion.engine;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The pool that ingestion runs execute on.
 *
 * <p>Runs are IO-bound — almost all of their wall-clock time is spent waiting on an upstream or on
 * a deliberate rate-limit sleep — so the pool is sized well above the core count.
 *
 * <p>The queue is bounded and the rejection policy is {@code AbortPolicy}, surfaced to callers as
 * an HTTP 429. An unbounded queue would accept every trigger and then quietly accumulate work
 * nobody is waiting for: with a rate-limited upstream, a backlog that outgrows the rate at which it
 * drains never recovers, and the only visible symptom is runs starting later and later. Refusing
 * the trigger makes the saturation immediate and legible.
 */
@Configuration
public class ExecutorConfig {

    @Bean(destroyMethod = "")
    public ExecutorService ingestionExecutor(
            @Value("${ingestion.executor.threads:8}") int threads,
            @Value("${ingestion.executor.queue-capacity:64}") int queueCapacity) {

        AtomicInteger counter = new AtomicInteger();
        ThreadPoolExecutor executor = new ThreadPoolExecutor(
                threads, threads,
                60L, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(queueCapacity),
                runnable -> {
                    Thread thread = new Thread(runnable, "ingest-" + counter.incrementAndGet());
                    // Non-daemon: a run holding a database transaction should not be killed
                    // abruptly by JVM exit. IngestionService.shutdown() drains the pool.
                    thread.setDaemon(false);
                    return thread;
                },
                new ThreadPoolExecutor.AbortPolicy());
        executor.allowCoreThreadTimeOut(true);
        return executor;
    }
}
