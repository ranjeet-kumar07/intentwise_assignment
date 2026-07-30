package com.intentwise.ingestion.engine;

import com.intentwise.ingestion.config.model.Enums.CursorFormat;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

/**
 * Converts an incremental watermark between its stored form and the wire format a source expects.
 *
 * <p>Watermarks are always stored as ISO-8601 instants regardless of what the source wants on the
 * wire, so a source that switches from epoch seconds to ISO dates does not orphan its existing
 * cursor.
 */
public final class CursorCodec {

    private static final DateTimeFormatter DATE = DateTimeFormatter.ISO_LOCAL_DATE.withZone(ZoneOffset.UTC);

    private CursorCodec() {
    }

    /** Renders a watermark in the format the source's {@code cursorParam} expects. */
    public static String encode(Instant watermark, CursorFormat format) {
        return switch (format) {
            case ISO8601 -> DateTimeFormatter.ISO_INSTANT.format(watermark);
            case EPOCH_SECONDS -> String.valueOf(watermark.getEpochSecond());
            case EPOCH_MILLIS -> String.valueOf(watermark.toEpochMilli());
            case DATE -> DATE.format(watermark);
        };
    }

    /** Parses a stored watermark. Stored values are ISO instants; anything else is legacy or manual. */
    public static Instant decode(String stored) {
        return com.intentwise.ingestion.extract.EventTimes.parse(stored)
                .orElseThrow(() -> new IllegalArgumentException(
                        "Stored cursor '%s' is not a recognisable timestamp".formatted(stored)));
    }

    public static String store(Instant watermark) {
        return DateTimeFormatter.ISO_INSTANT.format(watermark);
    }

    /**
     * Rewinds a watermark by the source's overlap window.
     *
     * <p>Re-reading a little data on every run is the standard defence against non-monotonic
     * upstream timestamps: a record written at 10:00:00 but only visible to the API at 10:00:30
     * would be skipped forever by a watermark that had already advanced past it. Deduplication on
     * natural key makes the overlap free in storage terms — it costs a few extra requests and
     * buys immunity to a class of silent data loss that is very hard to notice after the fact.
     */
    public static Instant applyOverlap(Instant watermark, String overlap) {
        if (overlap == null || overlap.isBlank()) {
            return watermark;
        }
        return watermark.minus(Duration.parse(overlap));
    }
}
