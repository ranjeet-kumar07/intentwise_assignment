package com.intentwise.ingestion.http;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

/**
 * The result of one HTTP call, after any retries.
 *
 * <p>Header names are normalised to lower case on construction. HTTP header names are
 * case-insensitive and different upstreams disagree about capitalisation ({@code Retry-After} vs
 * {@code retry-after}); normalising once here means every caller can look up a fixed spelling.
 *
 * @param status     HTTP status code
 * @param headers    response headers, keys lower-cased
 * @param body       response body as text
 * @param wireBytes  bytes actually received, before any gzip decoding. This is the number that
 *                   reflects what the transfer cost; the decoded string's length would overstate
 *                   it several-fold for a compressed JSON payload.
 * @param durationMs wall-clock time for the successful attempt
 * @param attempts   how many attempts it took, including the successful one
 */
public record FetchResponse(
        int status,
        Map<String, List<String>> headers,
        String body,
        int wireBytes,
        long durationMs,
        int attempts) {

    public FetchResponse {
        Map<String, List<String>> normalised = new LinkedHashMap<>();
        if (headers != null) {
            headers.forEach((k, v) -> {
                if (k != null) {
                    normalised.put(k.toLowerCase(Locale.ROOT), v == null ? List.of() : List.copyOf(v));
                }
            });
        }
        headers = Map.copyOf(normalised);
    }

    public Optional<String> header(String name) {
        List<String> values = headers.get(name.toLowerCase(Locale.ROOT));
        return values == null || values.isEmpty() ? Optional.empty() : Optional.of(values.getFirst());
    }

    public List<String> headerValues(String name) {
        return headers.getOrDefault(name.toLowerCase(Locale.ROOT), List.of());
    }

    public Optional<Long> headerAsLong(String name) {
        return header(name).flatMap(v -> {
            try {
                return Optional.of(Long.parseLong(v.trim()));
            } catch (NumberFormatException e) {
                return Optional.empty();
            }
        });
    }

    public boolean isSuccess() {
        return status >= 200 && status < 300;
    }

    public String contentType() {
        return header("content-type").map(v -> v.toLowerCase(Locale.ROOT)).orElse("");
    }

    /** A short body excerpt for error messages, so a 500 returning an HTML page does not flood the logs. */
    public String bodyExcerpt(int maxChars) {
        if (body == null) {
            return "";
        }
        String flattened = body.replaceAll("\\s+", " ").trim();
        return flattened.length() <= maxChars ? flattened : flattened.substring(0, maxChars) + "…";
    }
}
