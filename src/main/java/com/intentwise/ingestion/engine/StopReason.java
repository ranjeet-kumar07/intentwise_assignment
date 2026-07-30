package com.intentwise.ingestion.engine;

/**
 * Why a run stopped paginating.
 *
 * <p>Recorded on every run because "finished" and "gave up" look identical in a record count. A run
 * that ends on {@link #MAX_PAGES} probably did not ingest everything, and a run that ends on
 * {@link #LOOP_DETECTED} points at a misconfiguration — neither should be indistinguishable from
 * a clean {@link #EXHAUSTED}.
 */
public enum StopReason {
    /** The paginator reported no further pages. The normal, complete outcome. */
    EXHAUSTED,
    /** A page returned no records. */
    EMPTY_PAGE,
    /** Hit the configured {@code pagination.maxPages} ceiling; there is very likely more data. */
    MAX_PAGES,
    /** The next URL had already been fetched in this run — a paginator or upstream bug. */
    LOOP_DETECTED,
    /** An error ended the run. */
    ERROR,
    /** An operator cancelled it, or the service is shutting down. */
    CANCELLED
}
