package com.intentwise.ingestion.engine;

import com.intentwise.ingestion.config.SourceRegistry;
import com.intentwise.ingestion.config.model.SourceDefinition;
import com.intentwise.ingestion.engine.IngestionRun.Trigger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Periodically ingests every enabled source.
 *
 * <p>Disabled by default. A service that starts hitting third-party APIs on a timer the moment it
 * boots is both a bad citizen and a surprise to whoever deployed it — and for a reviewer running
 * this locally, an unexpected background run against a 60-requests-per-hour quota would exhaust it
 * before they had triggered anything themselves.
 *
 * <p>Sources already running are skipped rather than queued: with a schedule shorter than the run
 * time, queueing would build a backlog that never drains.
 */
@Component
@ConditionalOnProperty(name = "ingestion.scheduler.enabled", havingValue = "true")
public class IngestionScheduler {

    private static final Logger log = LoggerFactory.getLogger(IngestionScheduler.class);

    private final SourceRegistry registry;
    private final IngestionService ingestion;

    public IngestionScheduler(SourceRegistry registry, IngestionService ingestion) {
        this.registry = registry;
        this.ingestion = ingestion;
    }

    @Scheduled(cron = "${ingestion.scheduler.cron}")
    public void ingestAllEnabled() {
        List<SourceDefinition> due = registry.list().stream()
                .filter(SourceDefinition::enabled)
                .filter(def -> !ingestion.isRunning(def.name()))
                .toList();

        if (due.isEmpty()) {
            log.debug("Scheduled tick: nothing due");
            return;
        }
        log.info("Scheduled tick: triggering {} source(s)", due.size());
        for (SourceDefinition def : due) {
            try {
                ingestion.trigger(def.name(), Trigger.SCHEDULED);
            } catch (RuntimeException e) {
                // One source failing to schedule must not stop the rest of the tick.
                log.warn("Could not schedule '{}': {}", def.name(), e.getMessage());
            }
        }
    }
}
