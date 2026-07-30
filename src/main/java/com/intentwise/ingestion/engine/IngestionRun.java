package com.intentwise.ingestion.engine;

import java.time.Instant;
import java.util.UUID;

/**
 * The audit record for one execution of one source.
 *
 * <p>Written when the run starts and updated when it ends, so an in-flight run is visible and a
 * crashed one leaves a {@code RUNNING} row behind rather than vanishing. Being able to tell
 * "never started" from "started and died" is the difference between a five-minute diagnosis and an
 * afternoon of guessing.
 */
public record IngestionRun(
        UUID id,
        String sourceName,
        Status status,
        Trigger trigger,
        Instant startedAt,
        Instant finishedAt,
        Long durationMs,
        int pagesFetched,
        int httpRequests,
        long bytesDownloaded,
        long recordsExtracted,
        long recordsNew,
        long recordsUpdated,
        long recordsUnchanged,
        long recordsFailed,
        String cursorBefore,
        String cursorAfter,
        String stopReason,
        String errorType,
        String errorMessage) {

    public enum Status {
        RUNNING,
        /** Every page fetched and every record written. */
        SUCCEEDED,
        /**
         * Some pages succeeded, then something failed. The records already written are kept — see
         * {@code IngestionEngine} for why partial progress is committed rather than rolled back.
         */
        PARTIAL,
        /** Nothing usable was ingested. */
        FAILED,
        /** Stopped by an operator, or by shutdown. */
        CANCELLED
    }

    public enum Trigger {
        /** POST /api/v1/sources/{name}/ingest */
        MANUAL,
        /** The internal scheduler. */
        SCHEDULED
    }

    public boolean isTerminal() {
        return status != Status.RUNNING;
    }

    /** Total records that reached a sink, however they were classified. */
    public long recordsWritten() {
        return recordsNew + recordsUpdated + recordsUnchanged;
    }
}
