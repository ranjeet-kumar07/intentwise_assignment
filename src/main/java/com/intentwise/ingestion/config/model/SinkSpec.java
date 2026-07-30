package com.intentwise.ingestion.config.model;

import com.intentwise.ingestion.config.model.Enums.SinkType;

import java.util.Map;

/**
 * A destination for extracted records.
 *
 * @param type    which sink implementation to use
 * @param options implementation-specific settings, e.g. {@code directory} for the JSONL sink.
 *                Untyped on purpose: a new sink (S3, Kafka, BigQuery) should be addable by writing
 *                one class and registering it, without editing this record.
 */
public record SinkSpec(SinkType type, Map<String, String> options) {

    public static final SinkSpec JDBC_DEFAULT = new SinkSpec(SinkType.JDBC, Map.of());

    public SinkSpec {
        if (type == null) {
            throw new IllegalArgumentException("sinks[].type is required");
        }
        options = options == null ? Map.of() : Map.copyOf(options);
    }

    public String option(String key, String fallback) {
        return options.getOrDefault(key, fallback);
    }
}
