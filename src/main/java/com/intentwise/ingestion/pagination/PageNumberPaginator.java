package com.intentwise.ingestion.pagination;

import com.intentwise.ingestion.config.model.PaginationSpec;
import com.intentwise.ingestion.http.FetchRequest;
import com.intentwise.ingestion.util.Urls;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

/**
 * {@code ?page=1}, {@code ?page=2}, … — the most common style, and the one with the most ways to
 * run off the end.
 *
 * <p>Three stop conditions, in order of reliability:
 *
 * <ol>
 *   <li><b>An empty page.</b> Always trusted. Whatever the API claims about totals, a page with no
 *       records means there is nothing more to read.
 *   <li><b>A declared total page count</b> ({@code totalPagesPath}). Used when present, but only as
 *       a stop condition, never as a reason to keep going past an empty page — feeds shrink between
 *       requests and a stale total would otherwise drive the run into 404s.
 *   <li><b>{@code maxPages}.</b> The backstop, enforced by the engine.
 * </ol>
 *
 * <p>A short page is deliberately <em>not</em> treated as the last one here. Page-number APIs are
 * within their rights to return a partial page mid-feed (filtered rows, per-page caps), and
 * stopping early would silently truncate the ingest.
 */
public class PageNumberPaginator implements Paginator {

    private final FetchRequest seed;
    private final PaginationSpec spec;
    private int currentPage;

    public PageNumberPaginator(FetchRequest seed, PaginationSpec spec) {
        this.spec = spec;
        this.currentPage = spec.startPage();
        this.seed = seed.withUri(Urls.withQueryParams(seed.uri(), pageParams(currentPage)));
    }

    private Map<String, String> pageParams(int page) {
        Map<String, String> params = new LinkedHashMap<>();
        params.put(spec.pageParam(), String.valueOf(page));
        if (spec.limitParam() != null && spec.pageSize() != null) {
            params.put(spec.limitParam(), String.valueOf(spec.pageSize()));
        }
        return params;
    }

    @Override
    public FetchRequest firstRequest() {
        return seed;
    }

    @Override
    public Optional<FetchRequest> nextRequest(PageContext context) {
        if (context.recordsOnPage() == 0) {
            return Optional.empty();
        }
        Optional<Long> totalPages = JsonPaths.readLong(context.body(), spec.totalPagesPath());
        int nextPage = currentPage + 1;
        if (totalPages.isPresent()) {
            // startPage may be 0 or 1, so compare against the count of pages already consumed.
            long pagesConsumed = nextPage - spec.startPage();
            if (pagesConsumed >= totalPages.get()) {
                return Optional.empty();
            }
        }
        currentPage = nextPage;
        return Optional.of(context.request().withUri(
                Urls.withQueryParams(context.request().uri(), pageParams(currentPage))));
    }

    @Override
    public String describe() {
        return "page-number (%s, from %d)".formatted(spec.pageParam(), spec.startPage());
    }
}
