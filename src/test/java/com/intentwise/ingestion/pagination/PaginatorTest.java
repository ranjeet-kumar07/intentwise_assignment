package com.intentwise.ingestion.pagination;

import com.intentwise.ingestion.config.model.Enums.PaginationType;
import com.intentwise.ingestion.config.model.PaginationSpec;
import com.intentwise.ingestion.http.FetchRequest;
import com.intentwise.ingestion.http.FetchResponse;
import com.intentwise.ingestion.util.Json;
import com.intentwise.ingestion.util.Urls;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaginatorTest {

    private static FetchRequest seed(String url) {
        return FetchRequest.get(URI.create(url), Map.of());
    }

    private static PageContext page(FetchRequest request, String body, int records) {
        return page(request, body, records, Map.of());
    }

    private static PageContext page(FetchRequest request, String body, int records,
                                    Map<String, List<String>> headers) {
        FetchResponse response = new FetchResponse(200, headers, body, body.length(), 5, 1);
        return new PageContext(0, request, response, Json.parse(body), records, records);
    }

    @Nested
    class PageNumber {

        private final PaginationSpec spec = new PaginationSpec(
                PaginationType.PAGE_NUMBER, "page", 1, "$.info.pages",
                null, null, null, null, null, null, null, 50);

        @Test
        @DisplayName("seeds with the configured start page")
        void seedsWithStartPage() {
            Paginator paginator = new PageNumberPaginator(seed("https://a.com/x"), spec);
            assertThat(paginator.firstRequest().uri().toString()).isEqualTo("https://a.com/x?page=1");
        }

        @Test
        @DisplayName("advances one page at a time")
        void advances() {
            Paginator paginator = new PageNumberPaginator(seed("https://a.com/x"), spec);
            FetchRequest first = paginator.firstRequest();
            Optional<FetchRequest> next = paginator.nextRequest(page(first, "{\"info\":{\"pages\":5}}", 20));
            assertThat(next).isPresent();
            assertThat(Urls.queryParam(next.get().uri(), "page")).isEqualTo("2");
        }

        @Test
        @DisplayName("stops when the declared total page count is reached")
        void stopsAtDeclaredTotal() {
            Paginator paginator = new PageNumberPaginator(seed("https://a.com/x"), spec);
            FetchRequest current = paginator.firstRequest();
            // Walk to page 3 of 3.
            for (int i = 0; i < 2; i++) {
                current = paginator.nextRequest(page(current, "{\"info\":{\"pages\":3}}", 20)).orElseThrow();
            }
            assertThat(Urls.queryParam(current.uri(), "page")).isEqualTo("3");
            assertThat(paginator.nextRequest(page(current, "{\"info\":{\"pages\":3}}", 20))).isEmpty();
        }

        @Test
        @DisplayName("an empty page stops the walk regardless of the declared total")
        void emptyPageWinsOverStaleTotal() {
            // Feeds shrink between requests; trusting a stale total over an empty page would drive
            // the run into 404s.
            Paginator paginator = new PageNumberPaginator(seed("https://a.com/x"), spec);
            assertThat(paginator.nextRequest(page(paginator.firstRequest(), "{\"info\":{\"pages\":99}}", 0)))
                    .isEmpty();
        }

        @Test
        @DisplayName("a short page does NOT stop the walk")
        void shortPageContinues() {
            // Page-number APIs may legitimately return a partial page mid-feed; stopping here
            // would silently truncate the ingest.
            Paginator paginator = new PageNumberPaginator(seed("https://a.com/x"), spec);
            assertThat(paginator.nextRequest(page(paginator.firstRequest(), "{\"info\":{\"pages\":9}}", 3)))
                    .isPresent();
        }

        @Test
        @DisplayName("works with zero-based page numbering")
        void zeroBased() {
            PaginationSpec zeroBased = new PaginationSpec(
                    PaginationType.PAGE_NUMBER, "p", 0, "$.total_pages",
                    null, null, null, null, null, null, null, 50);
            Paginator paginator = new PageNumberPaginator(seed("https://a.com/x"), zeroBased);
            assertThat(Urls.queryParam(paginator.firstRequest().uri(), "p")).isEqualTo("0");

            FetchRequest next = paginator.nextRequest(
                    page(paginator.firstRequest(), "{\"total_pages\":2}", 10)).orElseThrow();
            assertThat(Urls.queryParam(next.uri(), "p")).isEqualTo("1");
            // Two pages consumed (0 and 1) of a declared 2 -> done.
            assertThat(paginator.nextRequest(page(next, "{\"total_pages\":2}", 10))).isEmpty();
        }
    }

    @Nested
    class OffsetLimit {

        private final PaginationSpec spec = new PaginationSpec(
                PaginationType.OFFSET_LIMIT, null, 0, null,
                "offset", "limit", 100, "$.count", null, null, null, 50);

        @Test
        @DisplayName("seeds with offset 0 and the configured limit")
        void seeds() {
            Paginator paginator = new OffsetLimitPaginator(seed("https://a.com/x"), spec);
            URI uri = paginator.firstRequest().uri();
            assertThat(Urls.queryParam(uri, "offset")).isEqualTo("0");
            assertThat(Urls.queryParam(uri, "limit")).isEqualTo("100");
        }

        @Test
        @DisplayName("advances by records actually returned, not by the requested limit")
        void advancesByActualCount() {
            // The bug this guards: an API that silently caps page size at 50 while we ask for 100.
            // Striding by 100 would skip 50 records per page and still report a clean run.
            PaginationSpec askFifty = new PaginationSpec(
                    PaginationType.OFFSET_LIMIT, null, 0, null,
                    "offset", "limit", 50, "$.count", null, null, null, 50);
            Paginator paginator = new OffsetLimitPaginator(seed("https://a.com/x"), askFifty);

            FetchRequest second = paginator.nextRequest(
                    page(paginator.firstRequest(), "{\"count\":500}", 50)).orElseThrow();
            assertThat(Urls.queryParam(second.uri(), "offset")).isEqualTo("50");

            FetchRequest third = paginator.nextRequest(page(second, "{\"count\":500}", 50)).orElseThrow();
            assertThat(Urls.queryParam(third.uri(), "offset")).isEqualTo("100");
        }

        @Test
        @DisplayName("a short page DOES stop the walk — the window overran the data")
        void shortPageStops() {
            Paginator paginator = new OffsetLimitPaginator(seed("https://a.com/x"), spec);
            assertThat(paginator.nextRequest(page(paginator.firstRequest(), "{\"count\":9999}", 40)))
                    .isEmpty();
        }

        @Test
        @DisplayName("stops once the declared total row count is covered")
        void stopsAtTotal() {
            Paginator paginator = new OffsetLimitPaginator(seed("https://a.com/x"), spec);
            assertThat(paginator.nextRequest(page(paginator.firstRequest(), "{\"count\":100}", 100)))
                    .isEmpty();
        }
    }

    @Nested
    class Cursor {

        private final PaginationSpec urlCursor = new PaginationSpec(
                PaginationType.CURSOR, null, null, null, null, null, null, null,
                "$.info.next", null, null, 50);

        @Test
        @DisplayName("follows an absolute next-URL from the body")
        void followsNextUrl() {
            Paginator paginator = new CursorPaginator(seed("https://rickandmortyapi.com/api/character"), urlCursor);
            String body = "{\"info\":{\"next\":\"https://rickandmortyapi.com/api/character?page=2\"}}";

            Optional<FetchRequest> next = paginator.nextRequest(page(paginator.firstRequest(), body, 20));

            assertThat(next).isPresent();
            assertThat(next.get().uri().toString()).isEqualTo("https://rickandmortyapi.com/api/character?page=2");
        }

        @Test
        @DisplayName("a null next means the last page")
        void nullNextEndsWalk() {
            Paginator paginator = new CursorPaginator(seed("https://a.com/x"), urlCursor);
            assertThat(paginator.nextRequest(page(paginator.firstRequest(), "{\"info\":{\"next\":null}}", 20)))
                    .isEmpty();
        }

        @Test
        @DisplayName("an opaque token is sent back as the configured parameter")
        void opaqueToken() {
            PaginationSpec tokenCursor = new PaginationSpec(
                    PaginationType.CURSOR, null, null, null, null, null, null, null,
                    "$.nextPageToken", "pageToken", null, 50);
            Paginator paginator = new CursorPaginator(seed("https://a.com/x"), tokenCursor);

            FetchRequest next = paginator.nextRequest(
                    page(paginator.firstRequest(), "{\"nextPageToken\":\"CAESBg==\"}", 10)).orElseThrow();

            assertThat(Urls.queryParam(next.uri(), "pageToken")).isEqualTo("CAESBg==");
        }

        @Test
        @DisplayName("a token with nowhere to go is a clear error, not a silent stop")
        void tokenWithoutParamFails() {
            Paginator paginator = new CursorPaginator(seed("https://a.com/x"), urlCursor);
            assertThatThrownBy(() -> paginator.nextRequest(
                    page(paginator.firstRequest(), "{\"info\":{\"next\":\"opaque-token\"}}", 10)))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("nextTokenParam");
        }
    }

    @Nested
    class LinkHeader {

        private final PaginationSpec spec = new PaginationSpec(
                PaginationType.LINK_HEADER, null, null, null, null, null, null, null,
                null, null, "next", 50);

        @Test
        @DisplayName("follows rel=next from the response header")
        void followsLinkHeader() {
            Paginator paginator = new LinkHeaderPaginator(seed("https://api.github.com/repos/a/b/issues"), spec);
            Map<String, List<String>> headers = Map.of("link",
                    List.of("<https://api.github.com/repositories/1/issues?page=2>; rel=\"next\""));

            Optional<FetchRequest> next = paginator.nextRequest(
                    page(paginator.firstRequest(), "[]", 30, headers));

            assertThat(next).isPresent();
            assertThat(next.get().uri().toString())
                    .isEqualTo("https://api.github.com/repositories/1/issues?page=2");
        }

        @Test
        @DisplayName("no Link header means the last page")
        void noLinkHeaderEndsWalk() {
            Paginator paginator = new LinkHeaderPaginator(seed("https://a.com/x"), spec);
            assertThat(paginator.nextRequest(page(paginator.firstRequest(), "[]", 30))).isEmpty();
        }
    }

    @Nested
    class SinglePage {

        @Test
        @DisplayName("never asks for a second page")
        void oneAndDone() {
            Paginator paginator = new SinglePagePaginator(seed("https://a.com/x"));
            assertThat(paginator.nextRequest(page(paginator.firstRequest(), "[]", 25))).isEmpty();
        }
    }
}
