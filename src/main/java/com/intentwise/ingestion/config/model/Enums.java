package com.intentwise.ingestion.config.model;

import com.fasterxml.jackson.annotation.JsonCreator;

/**
 * Enumerations describing the pluggable behaviours a source can select.
 *
 * <p>Every constant is parsed leniently ({@code page_number}, {@code PAGE-NUMBER} and
 * {@code pageNumber} all resolve) because these values are written by hand in YAML, but an
 * unrecognised value is still a hard error — a typo in a source definition must not silently
 * degrade into "no pagination" and quietly ingest one page of a million-record feed.
 */
public final class Enums {

    private Enums() {
    }

    static <E extends Enum<E>> E parse(Class<E> type, String raw, String field) {
        if (raw == null) {
            return null;
        }
        String normalised = raw.trim()
                .replaceAll("([a-z0-9])([A-Z])", "$1_$2")
                .replace('-', '_')
                .replace(' ', '_')
                .toUpperCase();
        try {
            return Enum.valueOf(type, normalised);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(
                    "Unsupported %s '%s'. Supported values: %s"
                            .formatted(field, raw, java.util.Arrays.toString(type.getEnumConstants())));
        }
    }

    /** How credentials are attached to an outbound request. */
    public enum AuthType {
        NONE,
        API_KEY,
        BEARER,
        BASIC,
        OAUTH2_CLIENT_CREDENTIALS;

        @JsonCreator
        public static AuthType from(String raw) {
            return parse(AuthType.class, raw, "auth.type");
        }
    }

    /** Where an API-key credential is placed. */
    public enum CredentialLocation {
        QUERY,
        HEADER;

        @JsonCreator
        public static CredentialLocation from(String raw) {
            return parse(CredentialLocation.class, raw, "auth.in");
        }
    }

    /** How to walk from one page of results to the next. */
    public enum PaginationType {
        /** Single request; the response is the whole dataset. */
        NONE,
        /** {@code ?page=1}, {@code ?page=2}, … */
        PAGE_NUMBER,
        /** {@code ?offset=0&limit=100}, {@code ?offset=100&limit=100}, … */
        OFFSET_LIMIT,
        /** The response body carries the next URL or an opaque token. */
        CURSOR,
        /** RFC 5988 {@code Link: <…>; rel="next"} response header. */
        LINK_HEADER;

        @JsonCreator
        public static PaginationType from(String raw) {
            return parse(PaginationType.class, raw, "pagination.type");
        }
    }

    /** How a run decides where to resume from. */
    public enum IncrementalMode {
        /** Always pull the full feed. */
        NONE,
        /** Send the highest watermark seen so far as a request parameter. */
        TIMESTAMP;

        @JsonCreator
        public static IncrementalMode from(String raw) {
            return parse(IncrementalMode.class, raw, "incremental.mode");
        }
    }

    /** Wire format for an incremental watermark. */
    public enum CursorFormat {
        ISO8601,
        EPOCH_SECONDS,
        EPOCH_MILLIS,
        DATE;

        @JsonCreator
        public static CursorFormat from(String raw) {
            return parse(CursorFormat.class, raw, "incremental.cursorFormat");
        }
    }

    /** Destination for extracted records. */
    public enum SinkType {
        /** Relational database — the default destination. */
        JDBC,
        /** Newline-delimited JSON on the local filesystem; stands in for object storage. */
        JSONL;

        @JsonCreator
        public static SinkType from(String raw) {
            return parse(SinkType.class, raw, "sinks[].type");
        }
    }
}
