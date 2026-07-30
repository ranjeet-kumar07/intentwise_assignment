package com.intentwise.ingestion.pagination;

import com.intentwise.ingestion.config.model.PaginationSpec;
import com.intentwise.ingestion.http.FetchRequest;
import com.intentwise.ingestion.util.Urls;

import java.net.URI;
import java.util.Optional;

/**
 * Follows a continuation value the response body carries — either a complete next-page URL
 * (Rick and Morty's {@code info.next}, PokéAPI's {@code next}) or an opaque token to feed back as a
 * query parameter (the {@code nextPageToken} style).
 *
 * <p>Which of the two it is comes from the shape of the value, not from extra configuration: a
 * value that parses as an absolute http(s) URI is followed directly, anything else is treated as a
 * token. That keeps the config honest for the many APIs whose docs are vague about it, and the
 * fallback is safe because {@code nextTokenParam} is required for the token case.
 *
 * <p>A next-URL is followed as given rather than being rebuilt from the configured base, since it
 * often carries server-chosen state (a snapshot id, a sort key) that must be preserved verbatim.
 */
public class CursorPaginator implements Paginator {

    private final FetchRequest seed;
    private final PaginationSpec spec;

    public CursorPaginator(FetchRequest seed, PaginationSpec spec) {
        this.seed = seed;
        this.spec = spec;
    }

    @Override
    public FetchRequest firstRequest() {
        return seed;
    }

    @Override
    public Optional<FetchRequest> nextRequest(PageContext context) {
        Optional<String> cursor = JsonPaths.readString(context.body(), spec.nextPath());
        if (cursor.isEmpty()) {
            return Optional.empty();
        }
        String value = cursor.get().trim();

        if (looksAbsolute(value)) {
            return Optional.of(context.request().withUri(Urls.resolveAgainst(context.request().uri(), value)));
        }
        if (spec.nextTokenParam() == null || spec.nextTokenParam().isBlank()) {
            throw new IllegalStateException(
                    ("pagination.nextPath yielded the opaque token '%s' rather than a URL, but "
                            + "pagination.nextTokenParam is not configured, so there is nowhere to put it")
                            .formatted(abbreviate(value)));
        }
        // Rebuild from the seed, not the previous page: the previous page's URI already carries the
        // prior token, and only replacing that one parameter keeps any other state intact.
        URI next = Urls.withQueryParam(context.request().uri(), spec.nextTokenParam(), value);
        return Optional.of(context.request().withUri(next));
    }

    private boolean looksAbsolute(String value) {
        try {
            URI uri = URI.create(value);
            return uri.isAbsolute() && uri.getHost() != null
                    && (uri.getScheme().equals("http") || uri.getScheme().equals("https"));
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    private String abbreviate(String value) {
        return value.length() <= 40 ? value : value.substring(0, 40) + "…";
    }

    @Override
    public String describe() {
        return "cursor (%s)".formatted(spec.nextPath());
    }
}
