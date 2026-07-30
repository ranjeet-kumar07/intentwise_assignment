package com.intentwise.ingestion.pagination;

import com.intentwise.ingestion.http.FetchRequest;

import java.util.Optional;

/** For endpoints that return their whole dataset in one response. */
public class SinglePagePaginator implements Paginator {

    private final FetchRequest seed;

    public SinglePagePaginator(FetchRequest seed) {
        this.seed = seed;
    }

    @Override
    public FetchRequest firstRequest() {
        return seed;
    }

    @Override
    public Optional<FetchRequest> nextRequest(PageContext context) {
        return Optional.empty();
    }

    @Override
    public String describe() {
        return "single page";
    }
}
