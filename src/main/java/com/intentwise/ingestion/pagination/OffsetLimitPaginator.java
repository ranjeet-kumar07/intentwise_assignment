package com.intentwise.ingestion.pagination;

import com.intentwise.ingestion.config.model.PaginationSpec;
import com.intentwise.ingestion.http.FetchRequest;
import com.intentwise.ingestion.util.Urls;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

/**
 * {@code ?offset=0&limit=100}, {@code ?offset=100&limit=100}, …
 *
 * <p>Unlike page-number pagination, a short page <em>is</em> a valid stop signal here: the contract
 * of offset/limit is "give me exactly this window", so fewer rows than requested means the window
 * ran past the end of the data.
 *
 * <p>The offset advances by the number of records actually returned rather than by the configured
 * limit. When an API silently caps the page size — asking for 500 and getting 100 is common — a
 * fixed stride would skip 400 records per page while reporting a clean run.
 */
public class OffsetLimitPaginator implements Paginator {

    private final FetchRequest seed;
    private final PaginationSpec spec;
    private long currentOffset;

    public OffsetLimitPaginator(FetchRequest seed, PaginationSpec spec) {
        this.spec = spec;
        this.currentOffset = spec.startPage() == null ? 0 : spec.startPage();
        this.seed = seed.withUri(Urls.withQueryParams(seed.uri(), windowParams(currentOffset)));
    }

    private Map<String, String> windowParams(long offset) {
        Map<String, String> params = new LinkedHashMap<>();
        params.put(spec.offsetParam(), String.valueOf(offset));
        if (spec.limitParam() != null) {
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
        int returned = context.recordsOnPage();
        if (returned == 0 || returned < spec.pageSize()) {
            return Optional.empty();
        }
        long nextOffset = currentOffset + returned;

        Optional<Long> total = JsonPaths.readLong(context.body(), spec.totalCountPath());
        if (total.isPresent() && nextOffset >= total.get()) {
            return Optional.empty();
        }
        currentOffset = nextOffset;
        return Optional.of(context.request().withUri(
                Urls.withQueryParams(context.request().uri(), windowParams(currentOffset))));
    }

    @Override
    public String describe() {
        return "offset-limit (%s/%s, size %d)".formatted(spec.offsetParam(), spec.limitParam(), spec.pageSize());
    }
}
