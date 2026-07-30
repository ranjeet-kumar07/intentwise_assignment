package com.intentwise.ingestion.engine;

import com.intentwise.ingestion.config.SourceRegistry;
import com.intentwise.ingestion.config.model.SourceDefinition;
import com.intentwise.ingestion.engine.IngestionRun.Status;
import com.intentwise.ingestion.engine.IngestionRun.Trigger;
import com.intentwise.ingestion.persistence.IngestionRunRepository;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * Owns run scheduling, concurrency and cancellation.
 *
 * <p><b>One run per source at a time.</b> Two concurrent runs of the same source would race on the
 * same rows and on the watermark, and would together exceed the rate limit the config declares.
 * Different sources still run in parallel, which is where the useful concurrency is anyway — the
 * bottleneck is one upstream's rate limit, not the pool.
 *
 * <p><b>Triggering is asynchronous.</b> {@code POST /ingest} returns a run id immediately rather
 * than holding an HTTP connection open for what may be several minutes of paginating a live API.
 */
@Service
public class IngestionService {

    private static final Logger log = LoggerFactory.getLogger(IngestionService.class);

    private final IngestionEngine engine;
    private final SourceRegistry registry;
    private final IngestionRunRepository runs;
    private final ExecutorService executor;

    /** Sources with a run in flight, and the future that would cancel it. */
    private final Map<String, Future<?>> inFlight = new ConcurrentHashMap<>();
    private final Map<UUID, String> runToSource = new ConcurrentHashMap<>();

    public IngestionService(IngestionEngine engine,
                            SourceRegistry registry,
                            IngestionRunRepository runs,
                            ExecutorService ingestionExecutor) {
        this.engine = engine;
        this.registry = registry;
        this.runs = runs;
        this.executor = ingestionExecutor;
    }

    /**
     * Tidies up runs orphaned by a crash.
     *
     * <p>A process killed mid-run leaves a row claiming to be RUNNING forever. Nothing else clears
     * it, and while it sits there any dashboard filtering on in-flight runs is lying.
     */
    @EventListener(ApplicationReadyEvent.class)
    public void reconcileOrphanedRuns() {
        int orphaned = runs.failOrphanedRuns();
        if (orphaned > 0) {
            log.warn("Marked {} run(s) as FAILED: they were still RUNNING at startup, so the process "
                    + "that owned them did not finish cleanly", orphaned);
        }
    }

    /**
     * Queues a run.
     *
     * @return the id of the queued run
     * @throws SourceBusyException     if that source already has a run in flight
     * @throws QueueFullException      if the executor cannot accept more work
     */
    public UUID trigger(String sourceName, Trigger triggerType) {
        SourceDefinition def = registry.require(sourceName);
        UUID runId = UUID.randomUUID();

        // computeIfAbsent so the busy check and the submit are atomic; checking then submitting
        // would let two concurrent triggers both pass the check.
        boolean[] submitted = {false};
        inFlight.compute(def.name(), (name, existing) -> {
            if (existing != null && !existing.isDone()) {
                return existing;
            }
            runToSource.put(runId, name);
            try {
                Future<?> future = executor.submit(() -> run(def, runId, triggerType));
                submitted[0] = true;
                return future;
            } catch (RejectedExecutionException e) {
                runToSource.remove(runId);
                throw new QueueFullException(name);
            }
        });

        if (!submitted[0]) {
            runToSource.remove(runId);
            throw new SourceBusyException(sourceName);
        }
        return runId;
    }

    /** Triggers several sources at once; each is independent, so one rejection does not block the rest. */
    public Map<String, Object> triggerAll(List<String> sourceNames, Trigger triggerType) {
        Map<String, Object> outcomes = new java.util.LinkedHashMap<>();
        for (String name : sourceNames) {
            try {
                outcomes.put(name, trigger(name, triggerType));
            } catch (RuntimeException e) {
                outcomes.put(name, e.getMessage());
            }
        }
        return outcomes;
    }

    private void run(SourceDefinition def, UUID runId, Trigger triggerType) {
        try {
            engine.execute(def, runId, triggerType);
        } catch (Throwable t) {
            // The engine records its own failures; anything escaping it is a defect in this layer,
            // and losing it silently inside an executor is how those stay invisible for months.
            log.error("[{}] run {} escaped the engine's own error handling", def.name(), runId, t);
        } finally {
            runToSource.remove(runId);
            inFlight.remove(def.name());
        }
    }

    /**
     * Requests cancellation of an in-flight run.
     *
     * <p>Interrupt-based, so it takes effect at the next page boundary rather than mid-request.
     * Records already written stay written and the run ends as {@code CANCELLED}.
     */
    public boolean cancel(UUID runId) {
        String sourceName = runToSource.get(runId);
        if (sourceName == null) {
            return false;
        }
        Future<?> future = inFlight.get(sourceName);
        return future != null && future.cancel(true);
    }

    public boolean isRunning(String sourceName) {
        Future<?> future = inFlight.get(sourceName);
        return future != null && !future.isDone();
    }

    public Optional<IngestionRun> findRun(UUID runId) {
        return runs.findById(runId);
    }

    public List<IngestionRun> recentRuns(String sourceName, Status status, int limit) {
        return runs.findRecent(sourceName, status, limit);
    }

    /**
     * Lets in-flight runs finish before the JVM exits.
     *
     * <p>Bounded at 30 seconds. A run interrupted at a page boundary keeps what it wrote and is
     * marked CANCELLED, which is a clean outcome; hanging shutdown indefinitely on a source that is
     * mid-way through 500 pages is not.
     */
    @PreDestroy
    public void shutdown() {
        log.info("Shutting down; waiting up to 30s for {} in-flight run(s)", inFlight.size());
        executor.shutdown();
        try {
            if (!executor.awaitTermination(30, TimeUnit.SECONDS)) {
                log.warn("Runs still in flight after 30s; interrupting them");
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    /** Thrown when a source already has a run in flight. */
    public static class SourceBusyException extends RuntimeException {
        public SourceBusyException(String sourceName) {
            super("Source '%s' already has a run in flight; wait for it to finish or cancel it"
                    .formatted(sourceName));
        }
    }

    /** Thrown when the executor is saturated. */
    public static class QueueFullException extends RuntimeException {
        public QueueFullException(String sourceName) {
            super("Ingestion queue is full; '%s' was not scheduled".formatted(sourceName));
        }
    }
}
