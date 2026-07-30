package com.intentwise.ingestion.config.model;

import java.util.List;

/**
 * How to find the records inside a response body.
 *
 * @param recordsPath   JSONPath to the array of records; {@code $} when the body is itself an array
 * @param idPath        JSONPath, relative to a record, yielding its natural key. When absent the
 *                      service falls back to hashing the record body, which still de-duplicates
 *                      byte-identical records but cannot detect an update to an existing one.
 * @param idFields      alternative to {@code idPath}: several fields combined into a composite key
 * @param timestampPath JSONPath, relative to a record, yielding the value that advances the
 *                      incremental watermark
 */
public record ExtractionSpec(
        String recordsPath,
        String idPath,
        List<String> idFields,
        String timestampPath) {

    public static final ExtractionSpec ROOT_ARRAY = new ExtractionSpec("$", null, null, null);

    public ExtractionSpec {
        recordsPath = recordsPath == null || recordsPath.isBlank() ? "$" : recordsPath.trim();
        idFields = idFields == null ? List.of() : List.copyOf(idFields);
    }

    public boolean hasNaturalKey() {
        return (idPath != null && !idPath.isBlank()) || !idFields.isEmpty();
    }
}
