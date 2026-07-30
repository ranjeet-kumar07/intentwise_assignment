package com.intentwise.ingestion.sink;

import com.intentwise.ingestion.extract.ExtractedRecord;
import com.intentwise.ingestion.persistence.WriteResult;

import java.util.List;
import java.util.UUID;

/**
 * A destination for extracted records.
 *
 * <p>The brief asks that the destination be extensible beyond a database — object storage, for
 * instance. This interface is that seam, and it is deliberately shaped to make an S3 sink natural
 * rather than merely possible:
 *
 * <ul>
 *   <li><b>Batch-oriented.</b> {@link #write} takes a page at a time, not a record at a time.
 *       Object stores charge and rate-limit per request, so a record-at-a-time interface would
 *       force every object-store implementation to buffer internally and reimplement batching.
 *   <li><b>Lifecycle hooks.</b> {@link #beginRun} and {@link #completeRun} exist because a
 *       file-shaped sink needs somewhere to open a stream and somewhere to close and commit it —
 *       and, critically, {@link #abortRun} gives it somewhere to <em>not</em> commit a partial
 *       object, which a database sink gets from transactions for free.
 *   <li><b>Reports {@link WriteResult}.</b> Sinks that can distinguish new from updated do; those
 *       that cannot report everything as inserted. Better an honest approximation from an
 *       append-only sink than a shared lie.
 * </ul>
 *
 * <p>Implementations must be safe to call from one run at a time; the engine serialises runs of the
 * same source.
 */
public interface Sink {

    /** Stable identifier used in logs and configuration. */
    String name();

    /** Called once before the first page. A no-op for stateless sinks. */
    default void beginRun(String sourceName, UUID runId) {
    }

    /**
     * Persists one page of records.
     *
     * @return what changed, as accurately as the sink can determine
     */
    WriteResult write(List<ExtractedRecord> records, UUID runId);

    /** Called after the last page of a run that finished cleanly. Flush and commit here. */
    default void completeRun(String sourceName, UUID runId) {
    }

    /**
     * Called instead of {@link #completeRun} when a run fails.
     *
     * <p>Whether to discard partial output is the sink's decision, not the engine's: for the
     * database sink the already-written pages are valuable and are kept, whereas a half-written
     * object in a bucket is usually worse than no object at all.
     */
    default void abortRun(String sourceName, UUID runId, Throwable cause) {
    }
}
