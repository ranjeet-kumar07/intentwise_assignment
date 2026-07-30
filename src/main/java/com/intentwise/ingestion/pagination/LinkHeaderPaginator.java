package com.intentwise.ingestion.pagination;

import com.intentwise.ingestion.config.model.PaginationSpec;
import com.intentwise.ingestion.http.FetchRequest;
import com.intentwise.ingestion.util.Urls;

import java.util.Optional;

/**
 * Follows the {@code Link: <…>; rel="next"} response header — GitHub's style, and the one
 * standardised by RFC 8288.
 *
 * <p>Structurally different from the body-cursor strategies in a way that matters for this design:
 * the continuation lives in the transport metadata, not in the payload, so a source can be
 * paginated without the extractor knowing anything about the envelope. It is also the reason
 * {@link Paginator} is handed the whole {@code FetchResponse} rather than just the parsed body.
 */
public class LinkHeaderPaginator implements Paginator {

    private final FetchRequest seed;
    private final PaginationSpec spec;

    public LinkHeaderPaginator(FetchRequest seed, PaginationSpec spec) {
        this.seed = seed;
        this.spec = spec;
    }

    @Override
    public FetchRequest firstRequest() {
        return seed;
    }

    @Override
    public Optional<FetchRequest> nextRequest(PageContext context) {
        return LinkHeaderParser.find(context.response().headerValues("link"), spec.linkRel())
                .map(link -> context.request().withUri(
                        Urls.resolveAgainst(context.request().uri(), link)));
    }

    @Override
    public String describe() {
        return "link-header (rel=%s)".formatted(spec.linkRel());
    }
}
