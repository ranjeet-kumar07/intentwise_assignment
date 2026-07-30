package com.intentwise.ingestion.config.model;

import com.intentwise.ingestion.config.model.Enums.CursorFormat;
import com.intentwise.ingestion.config.model.Enums.IncrementalMode;

/**
 * How a run resumes from where the previous run stopped.
 *
 * <p>Only a request-parameter watermark is implemented. It is the shape almost every real feed
 * exposes ({@code ?since=}, {@code ?updated_after=}, {@code ?start_date=}), and it is the only
 * shape that can be expressed generically — anything richer (opaque replication tokens, changelog
 * streams) needs source-specific knowledge and belongs behind a plugin, not in config.
 *
 * @param mode         {@code NONE} to always pull the full feed
 * @param cursorParam  query parameter used to send the stored watermark
 * @param cursorFormat wire format for the watermark
 * @param initialValue watermark to use on the very first run; when null the first run is a full pull
 * @param overlap      ISO-8601 duration re-read before the stored watermark on each run. Guards
 *                     against late-arriving rows on sources whose timestamps are not strictly
 *                     monotonic; deduplication makes the re-read harmless.
 */
public record IncrementalSpec(
        IncrementalMode mode,
        String cursorParam,
        CursorFormat cursorFormat,
        String initialValue,
        String overlap) {

    public static final IncrementalSpec NONE =
            new IncrementalSpec(IncrementalMode.NONE, null, null, null, null);

    public IncrementalSpec {
        mode = mode == null ? IncrementalMode.NONE : mode;
        cursorFormat = cursorFormat == null ? CursorFormat.ISO8601 : cursorFormat;
    }

    public boolean enabled() {
        return mode != IncrementalMode.NONE;
    }
}
