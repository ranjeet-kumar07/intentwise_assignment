package com.intentwise.ingestion.pagination;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Parses RFC 8288 (formerly 5988) {@code Link} headers:
 *
 * <pre>
 * Link: &lt;https://api.github.com/…?page=2&gt;; rel="next", &lt;https://api.github.com/…?page=8&gt;; rel="last"
 * </pre>
 *
 * <p>The naive implementation splits the header on commas, which is wrong: URLs legitimately
 * contain commas, and GitHub's own cursor tokens sometimes do. This scans for angle-bracketed
 * URI-references instead and reads the parameters that follow each one, so a comma inside a URL
 * cannot split a link in half and silently truncate a run at page one.
 *
 * <p>Multiple {@code Link} header lines are also handled — the header is repeatable, and some
 * proxies split it.
 */
public final class LinkHeaderParser {

    /** {@code <uri-ref>} followed by everything up to the next {@code <} that starts a new link. */
    private static final Pattern LINK = Pattern.compile("<([^>]*)>([^<]*)");

    /** {@code ; name=value} or {@code ; name="value"} */
    private static final Pattern PARAM = Pattern.compile(";\\s*([a-zA-Z*\\-]+)\\s*=\\s*(\"([^\"]*)\"|[^;,\\s]*)");

    private LinkHeaderParser() {
    }

    /**
     * Finds the URI-reference for a given relation across all {@code Link} header values.
     *
     * @param headerValues every {@code Link} header line on the response
     * @param rel          the relation to look for, compared case-insensitively
     */
    public static Optional<String> find(List<String> headerValues, String rel) {
        for (String header : headerValues) {
            Optional<String> match = findIn(header, rel);
            if (match.isPresent()) {
                return match;
            }
        }
        return Optional.empty();
    }

    static Optional<String> findIn(String header, String rel) {
        if (header == null || header.isBlank()) {
            return Optional.empty();
        }
        String wanted = rel.toLowerCase(Locale.ROOT);
        Matcher links = LINK.matcher(header);
        while (links.find()) {
            String uri = links.group(1).trim();
            Map<String, String> params = parseParams(links.group(2));
            String relValue = params.get("rel");
            if (relValue == null) {
                continue;
            }
            // rel is a space-separated list of relation types, per the spec.
            for (String token : relValue.toLowerCase(Locale.ROOT).split("\\s+")) {
                if (token.equals(wanted) && !uri.isEmpty()) {
                    return Optional.of(uri);
                }
            }
        }
        return Optional.empty();
    }

    private static Map<String, String> parseParams(String segment) {
        Map<String, String> params = new LinkedHashMap<>();
        if (segment == null) {
            return params;
        }
        Matcher matcher = PARAM.matcher(segment);
        while (matcher.find()) {
            String name = matcher.group(1).toLowerCase(Locale.ROOT);
            String quoted = matcher.group(3);
            params.put(name, quoted != null ? quoted : matcher.group(2));
        }
        return params;
    }
}
