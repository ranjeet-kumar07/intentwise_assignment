package com.intentwise.ingestion.pagination;

import com.jayway.jsonpath.DocumentContext;
import com.jayway.jsonpath.PathNotFoundException;

import java.util.Optional;

/**
 * Lenient JSONPath reads against a parsed response body.
 *
 * <p>A path that is absent, null, or of an unexpected type yields {@link Optional#empty()} rather
 * than throwing. That leniency is intentional and confined to pagination hints: APIs routinely
 * return {@code "next": null} on the final page, or omit a total count entirely, and neither is an
 * error. Record extraction, where a missing path really does mean the config is wrong, is strict.
 */
public final class JsonPaths {

    private JsonPaths() {
    }

    public static Optional<String> readString(DocumentContext body, String path) {
        return read(body, path).map(value -> value instanceof String s ? s : String.valueOf(value))
                .filter(s -> !s.isBlank() && !"null".equals(s));
    }

    public static Optional<Long> readLong(DocumentContext body, String path) {
        return read(body, path).flatMap(value -> {
            if (value instanceof Number n) {
                return Optional.of(n.longValue());
            }
            try {
                return Optional.of(Long.parseLong(String.valueOf(value).trim()));
            } catch (NumberFormatException e) {
                return Optional.empty();
            }
        });
    }

    private static Optional<Object> read(DocumentContext body, String path) {
        if (body == null || path == null || path.isBlank()) {
            return Optional.empty();
        }
        try {
            return Optional.ofNullable(body.read(path));
        } catch (PathNotFoundException e) {
            return Optional.empty();
        } catch (RuntimeException e) {
            // A malformed path is caught by the validator at registration time; anything reaching
            // here is a shape mismatch on this particular page, which is not fatal to the run.
            return Optional.empty();
        }
    }
}
