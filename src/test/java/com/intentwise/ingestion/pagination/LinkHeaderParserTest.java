package com.intentwise.ingestion.pagination;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class LinkHeaderParserTest {

    @Test
    @DisplayName("finds rel=next among several links")
    void findsNext() {
        String header = "<https://api.github.com/repos/x/y/issues?page=2>; rel=\"next\", "
                + "<https://api.github.com/repos/x/y/issues?page=8>; rel=\"last\"";

        assertThat(LinkHeaderParser.findIn(header, "next"))
                .contains("https://api.github.com/repos/x/y/issues?page=2");
        assertThat(LinkHeaderParser.findIn(header, "last"))
                .contains("https://api.github.com/repos/x/y/issues?page=8");
    }

    @Test
    @DisplayName("a comma inside a URL does not split the link")
    void commaInsideUrl() {
        // The failure this guards against: a naive header.split(",") parser sees three fragments
        // here, matches none of them as a well-formed link, reports no next page, and truncates
        // the run at page one while looking completely successful.
        String header = "<https://api.example.com/items?ids=1,2,3&page=2>; rel=\"next\", "
                + "<https://api.example.com/items?ids=1,2,3&page=9>; rel=\"last\"";

        assertThat(LinkHeaderParser.findIn(header, "next"))
                .contains("https://api.example.com/items?ids=1,2,3&page=2");
    }

    @Test
    @DisplayName("handles GitHub's base64 cursor tokens, which contain '=' and can contain ','")
    void base64CursorToken() {
        String header = "<https://api.github.com/repositories/6296790/issues?per_page=2&"
                + "after=Y3Vyc29yOnYyOpLPAAABn66W5yjPAAAAASqwu44%3D&page=2>; rel=\"next\"";

        assertThat(LinkHeaderParser.findIn(header, "next"))
                .hasValueSatisfying(uri -> assertThat(uri).contains("after=Y3Vyc29yOnYyOpLPAAABn66W5yjPAAAAASqwu44%3D"));
    }

    @Test
    @DisplayName("rel matching is case-insensitive and handles space-separated relation lists")
    void relVariants() {
        assertThat(LinkHeaderParser.findIn("<https://a/1>; rel=\"NEXT\"", "next")).contains("https://a/1");
        assertThat(LinkHeaderParser.findIn("<https://a/1>; rel=\"noopener next\"", "next")).contains("https://a/1");
        assertThat(LinkHeaderParser.findIn("<https://a/1>; rel=next", "next")).contains("https://a/1");
    }

    @Test
    @DisplayName("returns empty when the requested rel is absent — the normal last-page signal")
    void lastPage() {
        assertThat(LinkHeaderParser.findIn("<https://a/1>; rel=\"prev\"", "next")).isEmpty();
        assertThat(LinkHeaderParser.findIn("", "next")).isEmpty();
        assertThat(LinkHeaderParser.findIn(null, "next")).isEmpty();
    }

    @Test
    @DisplayName("searches across repeated Link header lines")
    void multipleHeaderLines() {
        List<String> headers = List.of(
                "<https://a/prev>; rel=\"prev\"",
                "<https://a/next>; rel=\"next\"");

        assertThat(LinkHeaderParser.find(headers, "next")).contains("https://a/next");
    }

    @Test
    @DisplayName("ignores extra link parameters such as title and type")
    void extraParams() {
        String header = "<https://a/1>; rel=\"next\"; title=\"Page 2\"; type=\"application/json\"";
        assertThat(LinkHeaderParser.findIn(header, "next")).contains("https://a/1");
    }
}
