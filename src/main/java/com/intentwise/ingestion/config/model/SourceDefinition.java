package com.intentwise.ingestion.config.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.util.List;

/**
 * A complete, self-contained description of one data source.
 *
 * <p>This record <em>is</em> the extensibility story. Onboarding a new API means writing one of
 * these — as a YAML file on the classpath or as a {@code POST /api/v1/sources} body — and nothing
 * else. No Java is written, nothing is recompiled, and the running service picks it up immediately.
 *
 * <p>Unknown properties are rejected rather than ignored ({@code ignoreUnknown = false}): a
 * misspelled {@code recordsPath} that silently defaults to {@code $} would produce a run that looks
 * successful while ingesting nothing useful.
 *
 * @param name        stable identifier, unique across sources; used in URLs and as the storage partition key
 * @param displayName human-readable label
 * @param description free text
 * @param enabled     whether scheduled ingestion may run this source; manual triggers ignore it
 * @param request     the seed HTTP request
 * @param auth        credential scheme
 * @param pagination  page-walking strategy
 * @param extraction  where records live in the response
 * @param incremental resume strategy
 * @param http        transport policy
 * @param sinks       destinations; defaults to the database
 * @param tags        free-form labels for grouping and filtering
 */
@JsonIgnoreProperties(ignoreUnknown = false)
public record SourceDefinition(
        String name,
        String displayName,
        String description,
        Boolean enabled,
        RequestSpec request,
        AuthSpec auth,
        PaginationSpec pagination,
        ExtractionSpec extraction,
        IncrementalSpec incremental,
        HttpSpec http,
        List<SinkSpec> sinks,
        List<String> tags) {

    public SourceDefinition {
        enabled = enabled == null || enabled;
        auth = auth == null ? AuthSpec.NONE : auth;
        pagination = pagination == null ? PaginationSpec.NONE : pagination;
        extraction = extraction == null ? ExtractionSpec.ROOT_ARRAY : extraction;
        incremental = incremental == null ? IncrementalSpec.NONE : incremental;
        http = http == null ? HttpSpec.DEFAULTS : http;
        sinks = sinks == null || sinks.isEmpty() ? List.of(SinkSpec.JDBC_DEFAULT) : List.copyOf(sinks);
        tags = tags == null ? List.of() : List.copyOf(tags);
        displayName = displayName == null || displayName.isBlank() ? name : displayName;
    }
}
