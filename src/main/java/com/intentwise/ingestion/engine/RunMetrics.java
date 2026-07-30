package com.intentwise.ingestion.engine;

import com.intentwise.ingestion.persistence.WriteResult;

import java.time.Instant;

/**
 * Mutable counters accumulated over a run.
 *
 * <p>Not thread-safe, and does not need to be: one run executes on one thread, and the engine
 * serialises runs of the same source. Making it concurrent would add cost to the hot path to
 * defend against a situation the engine already prevents.
 */
public class RunMetrics {

    private int pagesFetched;
    private int httpRequests;
    private long bytesDownloaded;
    private long recordsExtracted;
    private long recordsNew;
    private long recordsUpdated;
    private long recordsUnchanged;
    private long recordsFailed;
    private Instant highWatermark;

    public void pageFetched(int bodyBytes, int attempts) {
        pagesFetched++;
        // Every attempt is a real request against the upstream's quota, so retries are counted
        // too -- otherwise a run that retried 30 times looks as cheap as one that did not, and the
        // reason the rate limit was exhausted stays invisible.
        httpRequests += attempts;
        bytesDownloaded += bodyBytes;
    }

    /** Records attempts that failed outright, so a failed page still shows its quota cost. */
    public void requestsFailed(int attempts) {
        httpRequests += attempts;
    }

    public void recordsExtracted(long count) {
        recordsExtracted += count;
    }

    public void written(WriteResult result) {
        recordsNew += result.inserted();
        recordsUpdated += result.updated();
        recordsUnchanged += result.unchanged();
    }

    public void recordsFailed(long count) {
        recordsFailed += count;
    }

    /** Advances the incremental watermark, keeping the maximum event time seen. */
    public void observeEventTime(Instant eventTime) {
        if (eventTime == null) {
            return;
        }
        if (highWatermark == null || eventTime.isAfter(highWatermark)) {
            highWatermark = eventTime;
        }
    }

    public int pagesFetched() {
        return pagesFetched;
    }

    public int httpRequests() {
        return httpRequests;
    }

    public long bytesDownloaded() {
        return bytesDownloaded;
    }

    public long recordsExtracted() {
        return recordsExtracted;
    }

    public long recordsNew() {
        return recordsNew;
    }

    public long recordsUpdated() {
        return recordsUpdated;
    }

    public long recordsUnchanged() {
        return recordsUnchanged;
    }

    public long recordsFailed() {
        return recordsFailed;
    }

    public Instant highWatermark() {
        return highWatermark;
    }

    /** True when at least one page was written; decides PARTIAL versus FAILED on error. */
    public boolean madeProgress() {
        return recordsNew + recordsUpdated + recordsUnchanged > 0;
    }
}
