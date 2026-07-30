package com.intentwise.ingestion.util;

import com.jayway.jsonpath.Configuration;
import com.jayway.jsonpath.DocumentContext;
import com.jayway.jsonpath.JsonPath;
import com.jayway.jsonpath.spi.json.JacksonJsonProvider;
import com.jayway.jsonpath.spi.mapper.JacksonMappingProvider;

/**
 * Shared JSONPath parsing configuration.
 *
 * <p>Uses the Jackson providers rather than json-path's default json-smart ones so that everything
 * downstream — extraction, hashing, storage — works with a single JSON object model. Mixing the two
 * means values read through JSONPath come back as {@code net.minidev} types that Jackson then has
 * to re-serialise, which is both wasteful and a source of subtle number-formatting differences.
 *
 * <p>{@code SUPPRESS_EXCEPTIONS} is deliberately <em>not</em> enabled: callers decide what a missing
 * path means, and for record extraction it means the config is wrong.
 */
public final class Json {

    // No DEFAULT_PATH_LEAF_TO_NULL and no SUPPRESS_EXCEPTIONS: both turn "this path does not
    // exist" into "this path is null", which is exactly the distinction the extractor relies on to
    // catch a misspelled recordsPath. Callers that legitimately expect an absent path -- pagination
    // hints, mainly -- catch PathNotFoundException themselves in JsonPaths.
    private static final Configuration CONFIG = Configuration.builder()
            .jsonProvider(new JacksonJsonProvider())
            .mappingProvider(new JacksonMappingProvider())
            .build();

    private Json() {
    }

    /**
     * Parses a JSON document for path queries.
     *
     * @throws InvalidJsonException when the body is not JSON — which in practice usually means the
     *                              upstream returned an HTML error page or a captcha with a 200
     */
    public static DocumentContext parse(String body) {
        try {
            return JsonPath.using(CONFIG).parse(body);
        } catch (Exception e) {
            throw new InvalidJsonException(e.getMessage(), body, e);
        }
    }

    /** Thrown when a response body cannot be parsed as JSON. */
    public static class InvalidJsonException extends RuntimeException {
        private final String excerpt;

        public InvalidJsonException(String message, String body, Throwable cause) {
            super("Response is not valid JSON (%s). First 200 chars: %s"
                    .formatted(message, excerptOf(body)), cause);
            this.excerpt = excerptOf(body);
        }

        private static String excerptOf(String body) {
            if (body == null) {
                return "<empty>";
            }
            String flat = body.replaceAll("\\s+", " ").trim();
            return flat.length() <= 200 ? flat : flat.substring(0, 200) + "…";
        }

        public String excerpt() {
            return excerpt;
        }
    }
}
