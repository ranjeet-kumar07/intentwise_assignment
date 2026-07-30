package com.intentwise.ingestion.extract;

import java.time.Instant;

/**
 * One record pulled from a response, ready to hand to a sink.
 *
 * @param sourceName  the source it came from; the partition key in storage
 * @param naturalKey  the record's identity within that source. Derived from the configured id path
 *                    when there is one, otherwise the content hash — see {@link RecordExtractor}.
 * @param contentHash SHA-256 of the canonicalised payload, used to tell an unchanged record from an
 *                    updated one without comparing whole documents
 * @param payload     the record itself, as JSON text
 * @param eventTime   the record's own timestamp, when the source exposes one; drives the
 *                    incremental watermark
 * @param pageIndex   which page of the run it arrived on, for tracing
 */
public record ExtractedRecord(
        String sourceName,
        String naturalKey,
        String contentHash,
        String payload,
        Instant eventTime,
        int pageIndex) {
}
