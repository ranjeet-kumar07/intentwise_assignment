package com.intentwise.ingestion.config.model;

import com.intentwise.ingestion.config.model.Enums.PaginationType;

/**
 * How to walk a source's pages.
 *
 * <p>This is a union type expressed as one flat record: each {@link PaginationType} reads only the
 * fields relevant to it, and {@code SourceDefinitionValidator} rejects a definition that omits a
 * field its chosen strategy requires. A sealed hierarchy would be more type-safe, but it would also
 * force polymorphic YAML deserialisation on the people writing these files; a flat record with
 * validation keeps the config format obvious at the cost of some unused fields per source.
 *
 * @param type            pagination strategy
 * @param pageParam       PAGE_NUMBER: query parameter carrying the page index
 * @param startPage       PAGE_NUMBER: index of the first page (usually 0 or 1)
 * @param totalPagesPath  PAGE_NUMBER: JSONPath to the total page count, used as a stop condition
 * @param offsetParam     OFFSET_LIMIT: query parameter carrying the row offset
 * @param limitParam      OFFSET_LIMIT / PAGE_NUMBER: query parameter carrying the page size
 * @param pageSize        OFFSET_LIMIT / PAGE_NUMBER: rows to request per page
 * @param totalCountPath  OFFSET_LIMIT: JSONPath to the total row count, used as a stop condition
 * @param nextPath        CURSOR: JSONPath to the next URL or opaque token
 * @param nextTokenParam  CURSOR: query parameter to carry the token when {@code nextPath} is not a URL
 * @param linkRel         LINK_HEADER: the {@code rel} to follow, defaults to {@code next}
 * @param maxPages        hard stop on pages per run — the safety net against runaway pagination
 */
public record PaginationSpec(
        PaginationType type,
        String pageParam,
        Integer startPage,
        String totalPagesPath,
        String offsetParam,
        String limitParam,
        Integer pageSize,
        String totalCountPath,
        String nextPath,
        String nextTokenParam,
        String linkRel,
        Integer maxPages) {

    /** Default ceiling on pages per run. Deliberately finite: an unbounded loop against a live API is a bug, not a feature. */
    public static final int DEFAULT_MAX_PAGES = 50;

    public static final PaginationSpec NONE = new PaginationSpec(
            PaginationType.NONE, null, null, null, null, null, null, null, null, null, null, 1);

    public PaginationSpec {
        type = type == null ? PaginationType.NONE : type;
        linkRel = linkRel == null || linkRel.isBlank() ? "next" : linkRel.trim();
        if (type == PaginationType.NONE) {
            maxPages = 1;
        } else if (maxPages == null || maxPages < 1) {
            maxPages = DEFAULT_MAX_PAGES;
        }
        if (type == PaginationType.PAGE_NUMBER && startPage == null) {
            startPage = 1;
        }
        if (type == PaginationType.OFFSET_LIMIT && startPage == null) {
            startPage = 0;
        }
    }
}
