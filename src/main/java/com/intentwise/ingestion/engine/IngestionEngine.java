package com.intentwise.ingestion.engine;

import com.intentwise.ingestion.auth.Authenticator;
import com.intentwise.ingestion.auth.AuthenticatorFactory;
import com.intentwise.ingestion.config.model.SourceDefinition;
import com.intentwise.ingestion.engine.IngestionRun.Status;
import com.intentwise.ingestion.engine.IngestionRun.Trigger;
import com.intentwise.ingestion.extract.ExtractedRecord;
import com.intentwise.ingestion.extract.RecordExtractor;
import com.intentwise.ingestion.http.FetchRequest;
import com.intentwise.ingestion.http.FetchResponse;
import com.intentwise.ingestion.http.HttpFetchException;
import com.intentwise.ingestion.http.HttpFetcher;
import com.intentwise.ingestion.pagination.PageContext;
import com.intentwise.ingestion.pagination.Paginator;
import com.intentwise.ingestion.pagination.PaginatorFactory;
import com.intentwise.ingestion.persistence.CursorRepository;
import com.intentwise.ingestion.persistence.IngestionRunRepository;
import com.intentwise.ingestion.persistence.WriteResult;
import com.intentwise.ingestion.sink.Sink;
import com.intentwise.ingestion.sink.SinkFactory;
import com.intentwise.ingestion.util.Json;
import com.jayway.jsonpath.DocumentContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * Runs one ingestion: seed request, page loop, extract, write, advance the watermark.
 *
 * <p>Three decisions shape everything here.
 *
 * <p><b>Pages stream; they do not accumulate.</b> Each page is fetched, extracted, written and
 * discarded before the next is requested. Buffering the whole dataset to write once at the end
 * would be simpler, but it makes memory usage a function of how much data the upstream happens to
 * hold, and a source that grows past the heap fails on the last page having stored nothing.
 *
 * <p><b>Partial progress is kept.</b> A run that dies at page 40 of 50 keeps those 40 pages and is
 * marked {@link Status#PARTIAL}. Because writes are keyed upserts, the retry is idempotent, so
 * keeping the data costs nothing in correctness and saves paying the upstream's rate limit twice.
 *
 * <p><b>The watermark advances only on a clean finish.</b> Moving it per page would recover faster,
 * but a run that fails at page 40 would have moved it past data it never wrote, and the next run
 * would skip those records permanently. Re-reading pages is cheap; silent data loss is not.
 */
@Service
public class IngestionEngine {

    private static final Logger log = LoggerFactory.getLogger(IngestionEngine.class);

    private final HttpFetcher fetcher;
    private final AuthenticatorFactory authenticators;
    private final PaginatorFactory paginators;
    private final RecordExtractor extractor;
    private final SinkFactory sinks;
    private final IngestionRunRepository runs;
    private final CursorRepository cursors;

    public IngestionEngine(HttpFetcher fetcher,
                           AuthenticatorFactory authenticators,
                           PaginatorFactory paginators,
                           RecordExtractor extractor,
                           SinkFactory sinks,
                           IngestionRunRepository runs,
                           CursorRepository cursors) {
        this.fetcher = fetcher;
        this.authenticators = authenticators;
        this.paginators = paginators;
        this.extractor = extractor;
        this.sinks = sinks;
        this.runs = runs;
        this.cursors = cursors;
    }

    /**
     * Executes a run to completion on the calling thread.
     *
     * @param runId  pre-allocated so the caller can return it before the run finishes
     * @return the terminal run record, which is also persisted
     */
    public IngestionRun execute(SourceDefinition def, UUID runId, Trigger trigger) {
        Instant startedAt = Instant.now();
        String cursorBefore = cursors.find(def.name()).orElse(null);

        runs.insertStarted(new IngestionRun(runId, def.name(), Status.RUNNING, trigger, startedAt,
                null, null, 0, 0, 0, 0, 0, 0, 0, 0, cursorBefore, null, null, null, null));

        RunMetrics metrics = new RunMetrics();
        List<Sink> activeSinks = sinks.create(def);
        StopReason stopReason = StopReason.EXHAUSTED;
        Throwable failure = null;

        try {
            activeSinks.forEach(sink -> sink.beginRun(def.name(), runId));
            stopReason = paginate(def, runId, cursorBefore, metrics, activeSinks);
            activeSinks.forEach(sink -> sink.completeRun(def.name(), runId));
        } catch (Throwable t) {
            failure = t;
            stopReason = (t instanceof InterruptedException || Thread.currentThread().isInterrupted())
                    ? StopReason.CANCELLED
                    : StopReason.ERROR;
            for (Sink sink : activeSinks) {
                try {
                    sink.abortRun(def.name(), runId, t);
                } catch (RuntimeException abortFailure) {
                    // An abort that throws must not mask the error that caused it.
                    log.error("[{}] sink '{}' failed during abort", def.name(), sink.name(), abortFailure);
                }
            }
        }

        IngestionRun finished = finalise(def, runId, trigger, startedAt, cursorBefore,
                metrics, stopReason, failure);
        runs.update(finished);
        logOutcome(def, finished);
        return finished;
    }

    private StopReason paginate(SourceDefinition def,
                                UUID runId,
                                String cursorBefore,
                                RunMetrics metrics,
                                List<Sink> activeSinks) {
        Authenticator authenticator = authenticators.create(def);
        FetchRequest seed = buildSeedRequest(def, cursorBefore);
        Paginator paginator = paginators.create(def, seed);

        log.info("[{}] run {} starting: {} pagination, {} auth, max {} pages{}",
                def.name(), runId, paginator.describe(), def.auth().type(),
                def.pagination().maxPages(),
                cursorBefore == null ? "" : ", resuming from " + cursorBefore);

        // Guards against a paginator or upstream that hands back a page it already served. Without
        // it, a cursor stuck on its own value paginates forever within maxPages, re-ingesting the
        // same records and burning the entire rate-limit budget on one page of data.
        Set<URI> visited = new HashSet<>();

        Optional<FetchRequest> next = Optional.of(paginator.firstRequest());
        int pageIndex = 0;

        while (next.isPresent()) {
            if (Thread.currentThread().isInterrupted()) {
                return StopReason.CANCELLED;
            }
            if (pageIndex >= def.pagination().maxPages()) {
                log.warn("[{}] stopping at the {}-page ceiling; there is probably more data upstream",
                        def.name(), def.pagination().maxPages());
                return StopReason.MAX_PAGES;
            }
            FetchRequest request = next.get();
            if (!visited.add(request.uri())) {
                log.error("[{}] pagination revisited {} — stopping to avoid an infinite loop",
                        def.name(), request.redactedUri());
                return StopReason.LOOP_DETECTED;
            }

            FetchResponse response;
            try {
                response = fetcher.fetch(authenticator.apply(request), def.http(), def.name());
            } catch (HttpFetchException e) {
                // Attempts that ended in failure still hit the upstream and still spent its quota.
                // Without this the run reports 0 requests for a page that burned five, and the
                // reason the rate limit ran out stays invisible in exactly the runs where it
                // matters most.
                metrics.requestsFailed(e.attempts());
                throw e;
            }
            metrics.pageFetched(response.wireBytes(), response.attempts());

            DocumentContext body = Json.parse(response.body());
            List<ExtractedRecord> records = extractor.extract(def, body, pageIndex, pageIndex == 0);
            metrics.recordsExtracted(records.size());
            records.forEach(record -> metrics.observeEventTime(record.eventTime()));

            writeToSinks(activeSinks, records, runId, metrics, def);

            log.debug("[{}] page {} -> {} records in {}ms", def.name(), pageIndex, records.size(),
                    response.durationMs());

            if (records.isEmpty() && pageIndex > 0) {
                return StopReason.EMPTY_PAGE;
            }

            PageContext context = new PageContext(pageIndex, request, response, body,
                    records.size(), metrics.recordsExtracted());
            next = paginator.nextRequest(context);
            pageIndex++;
        }
        return StopReason.EXHAUSTED;
    }

    /**
     * Writes one page to every configured sink.
     *
     * <p>The first sink's classification is the one that counts toward the run's totals. Sinks
     * disagree legitimately — an append-only file sink calls everything new while the database
     * knows most of it is unchanged — and summing them would produce counts larger than the number
     * of records that actually existed.
     */
    private void writeToSinks(List<Sink> activeSinks,
                              List<ExtractedRecord> records,
                              UUID runId,
                              RunMetrics metrics,
                              SourceDefinition def) {
        if (records.isEmpty()) {
            return;
        }
        WriteResult primary = null;
        for (Sink sink : activeSinks) {
            WriteResult result = sink.write(records, runId);
            if (primary == null) {
                primary = result;
            }
        }
        metrics.written(primary == null ? WriteResult.EMPTY : primary);
        if (activeSinks.isEmpty()) {
            log.warn("[{}] no sinks configured; {} records were fetched and discarded",
                    def.name(), records.size());
        }
    }

    /** Builds the first request: base URL, static query and headers, plus the incremental cursor. */
    private FetchRequest buildSeedRequest(SourceDefinition def, String cursorBefore) {
        Map<String, String> query = def.request().mutableQuery();

        if (def.incremental().enabled() && cursorBefore != null) {
            Instant watermark = CursorCodec.applyOverlap(
                    CursorCodec.decode(cursorBefore), def.incremental().overlap());
            query.put(def.incremental().cursorParam(),
                    CursorCodec.encode(watermark, def.incremental().cursorFormat()));
        } else if (def.incremental().enabled() && def.incremental().initialValue() != null) {
            query.put(def.incremental().cursorParam(), def.incremental().initialValue());
        }

        Map<String, String> headers = new LinkedHashMap<>(def.request().headers());
        headers.putIfAbsent("Accept", "application/json");

        URI uri = com.intentwise.ingestion.util.Urls.build(def.request().seedUrl(), query);
        return new FetchRequest(def.request().method(), uri, headers, null, Set.of());
    }

    private IngestionRun finalise(SourceDefinition def,
                                  UUID runId,
                                  Trigger trigger,
                                  Instant startedAt,
                                  String cursorBefore,
                                  RunMetrics metrics,
                                  StopReason stopReason,
                                  Throwable failure) {
        Instant finishedAt = Instant.now();
        Status status = statusFor(stopReason, failure, metrics);

        // Only a clean finish advances the watermark -- see the class docs.
        String cursorAfter = cursorBefore;
        if (status == Status.SUCCEEDED && def.incremental().enabled() && metrics.highWatermark() != null) {
            cursorAfter = CursorCodec.store(metrics.highWatermark());
            cursors.save(def.name(), cursorAfter, runId);
        }

        return new IngestionRun(
                runId,
                def.name(),
                status,
                trigger,
                startedAt,
                finishedAt,
                Duration.between(startedAt, finishedAt).toMillis(),
                metrics.pagesFetched(),
                metrics.httpRequests(),
                metrics.bytesDownloaded(),
                metrics.recordsExtracted(),
                metrics.recordsNew(),
                metrics.recordsUpdated(),
                metrics.recordsUnchanged(),
                metrics.recordsFailed(),
                cursorBefore,
                cursorAfter,
                stopReason.name(),
                failure == null ? null : failure.getClass().getSimpleName(),
                failure == null ? null : failure.getMessage());
    }

    private Status statusFor(StopReason stopReason, Throwable failure, RunMetrics metrics) {
        if (stopReason == StopReason.CANCELLED) {
            return Status.CANCELLED;
        }
        if (failure == null) {
            return Status.SUCCEEDED;
        }
        // Distinguishing these matters operationally: PARTIAL means data landed and a retry will
        // top it up, FAILED means nothing landed and something is properly broken.
        return metrics.madeProgress() ? Status.PARTIAL : Status.FAILED;
    }

    private void logOutcome(SourceDefinition def, IngestionRun run) {
        String summary = "[%s] run %s %s in %dms: %d pages, %d requests, %s of payload, "
                .formatted(def.name(), run.id(), run.status(), run.durationMs(),
                        run.pagesFetched(), run.httpRequests(), humanBytes(run.bytesDownloaded()))
                + "%d extracted (%d new, %d updated, %d unchanged), stopped on %s"
                .formatted(run.recordsExtracted(), run.recordsNew(), run.recordsUpdated(),
                        run.recordsUnchanged(), run.stopReason());

        if (run.status() == Status.SUCCEEDED) {
            log.info(summary);
        } else {
            log.error("{} — {}: {}", summary, run.errorType(), run.errorMessage());
        }
    }

    private String humanBytes(long bytes) {
        if (bytes < 1024) {
            return bytes + "B";
        }
        if (bytes < 1024 * 1024) {
            return "%.1fKB".formatted(bytes / 1024.0);
        }
        return "%.1fMB".formatted(bytes / (1024.0 * 1024.0));
    }
}
