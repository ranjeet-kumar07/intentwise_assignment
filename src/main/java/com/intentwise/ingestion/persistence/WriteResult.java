package com.intentwise.ingestion.persistence;

/**
 * What a batch write actually changed.
 *
 * <p>Distinguishing these three is the difference between "the pipeline ran" and "the pipeline did
 * something". A nightly run reporting 50,000 records written looks healthy right up until you
 * notice all 50,000 were unchanged and the upstream stopped updating a week ago.
 */
public record WriteResult(long inserted, long updated, long unchanged) {

    public static final WriteResult EMPTY = new WriteResult(0, 0, 0);

    public WriteResult plus(WriteResult other) {
        return new WriteResult(
                inserted + other.inserted,
                updated + other.updated,
                unchanged + other.unchanged);
    }

    public long total() {
        return inserted + updated + unchanged;
    }
}
