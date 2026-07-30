package com.intentwise.ingestion.api.dto;

import com.intentwise.ingestion.config.model.SourceDefinition;
import com.intentwise.ingestion.engine.IngestionRun;
import com.intentwise.ingestion.persistence.RecordRepository.StoredRecord;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Response shapes for the REST API.
 *
 * <p>Separate from the domain records so that the wire format is a deliberate choice rather than a
 * side effect of an internal refactor — and, more importantly here, so that credential fields never
 * leave the process. {@link SourceSummary} exposes the auth <em>type</em> but never the
 * {@code ${env:…}} reference or its resolved value.
 */
public final class Dtos {

    private Dtos() {
    }

    /** A registered source, with its credentials elided. */
    public record SourceSummary(
            String name,
            String displayName,
            String description,
            boolean enabled,
            String baseUrl,
            String path,
            String authType,
            String paginationType,
            Integer maxPages,
            String recordsPath,
            boolean incremental,
            List<String> sinks,
            List<String> tags,
            RunSummary lastRun,
            Long storedRecords,
            boolean running) {

        public static SourceSummary of(SourceDefinition def,
                                       IngestionRun lastRun,
                                       Long storedRecords,
                                       boolean running) {
            return new SourceSummary(
                    def.name(),
                    def.displayName(),
                    def.description(),
                    def.enabled(),
                    def.request().baseUrl(),
                    def.request().path(),
                    def.auth().type().name().toLowerCase(),
                    def.pagination().type().name().toLowerCase(),
                    def.pagination().maxPages(),
                    def.extraction().recordsPath(),
                    def.incremental().enabled(),
                    def.sinks().stream().map(s -> s.type().name().toLowerCase()).toList(),
                    def.tags(),
                    lastRun == null ? null : RunSummary.of(lastRun),
                    storedRecords,
                    running);
        }
    }

    /** The outcome of a run. */
    public record RunSummary(
            UUID runId,
            String source,
            String status,
            String trigger,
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
            String cursorBefore,
            String cursorAfter,
            String stopReason,
            String errorType,
            String errorMessage) {

        public static RunSummary of(IngestionRun run) {
            return new RunSummary(
                    run.id(), run.sourceName(), run.status().name(), run.trigger().name(),
                    run.startedAt(), run.finishedAt(), run.durationMs(),
                    run.pagesFetched(), run.httpRequests(), run.bytesDownloaded(),
                    run.recordsExtracted(), run.recordsNew(), run.recordsUpdated(), run.recordsUnchanged(),
                    run.cursorBefore(), run.cursorAfter(), run.stopReason(),
                    run.errorType(), run.errorMessage());
        }
    }

    /** Acknowledgement for an asynchronously queued run. */
    public record TriggerAccepted(UUID runId, String source, String status, String pollUrl) {
        public static TriggerAccepted of(UUID runId, String source) {
            return new TriggerAccepted(runId, source, "QUEUED", "/api/v1/runs/" + runId);
        }
    }

    /** A stored record. The payload is inlined as raw JSON rather than as an escaped string. */
    public record RecordView(
            String source,
            String naturalKey,
            String contentHash,
            Object payload,
            Instant eventTime,
            Instant firstSeenAt,
            Instant lastSeenAt,
            int revision) {

        public static RecordView of(StoredRecord record, Object parsedPayload) {
            return new RecordView(
                    record.sourceName(), record.naturalKey(), record.contentHash(), parsedPayload,
                    record.eventTime(), record.firstSeenAt(), record.lastSeenAt(), record.revision());
        }
    }

    /** A page of results. */
    public record Page<T>(List<T> items, int count, int limit, int offset) {
        public static <T> Page<T> of(List<T> items, int limit, int offset) {
            return new Page<>(items, items.size(), limit, offset);
        }
    }

    /** RFC 7807-ish error body. */
    public record ApiError(String error, String message, List<String> details, Instant timestamp) {
        public static ApiError of(String error, String message, List<String> details) {
            return new ApiError(error, message, details == null ? List.of() : details, Instant.now());
        }
    }

    /** Aggregate view for the demo landing endpoint. */
    public record ServiceStats(
            int registeredSources,
            long totalRecords,
            long runsSucceeded,
            long runsFailed,
            long runsPartial,
            long runsInFlight,
            Map<String, Long> recordsBySource) {
    }
}
