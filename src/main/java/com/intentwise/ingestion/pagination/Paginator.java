package com.intentwise.ingestion.pagination;

import com.intentwise.ingestion.http.FetchRequest;

import java.util.Optional;

/**
 * Walks a source's pages.
 *
 * <p>Modelled as "given the page just fetched, what is the next request?" rather than as an
 * {@code Iterable<Page>}. The difference matters: cursor and Link-header pagination cannot know the
 * next URL until the current response is in hand, and page-number pagination cannot know when to
 * stop until it sees how many records came back. A pull-style iterator would have to fetch eagerly
 * to answer {@code hasNext()}, wasting a request against a rate-limited API on every run.
 *
 * <p>Implementations are stateful and single-run. The engine, not the paginator, enforces
 * {@code maxPages} and detects repeated URLs.
 */
public interface Paginator {

    /** The seed request, before authentication is applied. */
    FetchRequest firstRequest();

    /** @return the next request, or empty when the source is exhausted */
    Optional<FetchRequest> nextRequest(PageContext context);

    /** Short human-readable description of the strategy, for run logs. */
    String describe();
}
