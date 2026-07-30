package com.intentwise.ingestion.util;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class UrlsTest {

    @Test
    @DisplayName("adds a query parameter to a URL that has none")
    void addsFirstParam() {
        URI result = Urls.withQueryParam(URI.create("https://api.example.com/items"), "page", "2");
        assertThat(result.toString()).isEqualTo("https://api.example.com/items?page=2");
    }

    @Test
    @DisplayName("replaces an existing parameter rather than duplicating it")
    void replacesExisting() {
        URI result = Urls.withQueryParam(URI.create("https://api.example.com/items?page=1&x=y"), "page", "2");
        assertThat(result.toString()).isEqualTo("https://api.example.com/items?page=2&x=y");
        assertThat(result.toString()).doesNotContain("page=1");
    }

    @Test
    @DisplayName("preserves an already-encoded cursor token instead of double-encoding it")
    void doesNotDoubleEncodeCursorTokens() {
        // GitHub's Link headers carry base64 cursors whose '=' padding arrives as %3D. Re-encoding
        // that into %253D still produces a valid request -- it just silently returns the wrong
        // page, which is the worst possible failure mode.
        URI withCursor = URI.create(
                "https://api.github.com/repositories/1/issues?after=Y3Vyc29yOnYyOpLPAAABn66W5yjPAAAAASqwu44%3D");

        URI result = Urls.withQueryParam(withCursor, "per_page", "50");

        assertThat(Urls.queryParam(result, "after")).isEqualTo("Y3Vyc29yOnYyOpLPAAABn66W5yjPAAAAASqwu44=");
        assertThat(result.toString()).doesNotContain("%253D");
    }

    @Test
    @DisplayName("encodes values that need it")
    void encodesSpecialCharacters() {
        URI result = Urls.withQueryParam(URI.create("https://api.example.com/s"), "q", "a b&c=d");
        assertThat(Urls.queryParam(result, "q")).isEqualTo("a b&c=d");
        assertThat(result.getRawQuery()).doesNotContain(" ");
    }

    @Test
    @DisplayName("keeps parameter order stable so repeated URLs compare equal for loop detection")
    void stableOrdering() {
        Map<String, String> params = new LinkedHashMap<>();
        params.put("b", "2");
        params.put("a", "1");
        URI first = Urls.build("https://api.example.com/x", params);
        URI second = Urls.build("https://api.example.com/x", params);
        assertThat(first).isEqualTo(second);
    }

    @Test
    @DisplayName("resolves a relative next-link against the page it came from")
    void resolvesRelativeLink() {
        URI current = URI.create("https://api.example.com/v1/items?page=1");
        assertThat(Urls.resolveAgainst(current, "/v1/items?page=2").toString())
                .isEqualTo("https://api.example.com/v1/items?page=2");
    }

    @Test
    @DisplayName("an absolute next-link on a different path is followed verbatim")
    void followsAbsoluteLinkVerbatim() {
        // GitHub's Link headers point at /repositories/{id}/issues, not the /repos/{owner}/{repo}
        // path the run started from. Rebuilding from the configured base URL would break that.
        URI current = URI.create("https://api.github.com/repos/spring-projects/spring-boot/issues");
        URI next = Urls.resolveAgainst(current, "https://api.github.com/repositories/6296790/issues?page=2");
        assertThat(next.getPath()).isEqualTo("/repositories/6296790/issues");
    }

    @Test
    @DisplayName("rejects a next-link that cannot be resolved to an absolute URL")
    void rejectsUnresolvableLink() {
        assertThatThrownBy(() -> Urls.resolveAgainst(URI.create("file:///tmp/x"), "nowhere"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("removes a parameter")
    void removesParam() {
        URI result = Urls.withoutQueryParam(URI.create("https://a.com/x?p=1&q=2"), "p");
        assertThat(result.toString()).isEqualTo("https://a.com/x?q=2");
    }
}
