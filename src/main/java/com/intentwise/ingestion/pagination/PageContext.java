package com.intentwise.ingestion.pagination;

import com.intentwise.ingestion.http.FetchRequest;
import com.intentwise.ingestion.http.FetchResponse;
import com.jayway.jsonpath.DocumentContext;

/**
 * Everything a paginator needs to decide whether there is another page, and what it looks like.
 *
 * @param pageIndex        zero-based index of the page just fetched
 * @param request          the request that produced it
 * @param response         the raw response
 * @param body             the parsed response body, shared so each paginator does not re-parse it
 * @param recordsOnPage    records extracted from this page — the most reliable "are we done?" signal
 * @param recordsSoFar     running total across the run
 */
public record PageContext(
        int pageIndex,
        FetchRequest request,
        FetchResponse response,
        DocumentContext body,
        int recordsOnPage,
        long recordsSoFar) {
}
