package com.intentwise.ingestion.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Resolves credential placeholders in source definitions at request time.
 *
 * <p>Supported forms, resolved against environment variables first and then Spring properties:
 * <pre>
 *   ${env:GITHUB_TOKEN}                 required — a missing value fails the run
 *   ${env:NASA_API_KEY:-DEMO_KEY}       optional — falls back to the literal after ':-'
 * </pre>
 *
 * <p>Two properties matter here. First, resolution happens when a request is built, not when the
 * definition is loaded, so the stored definition never contains a secret and neither does the JSON
 * that {@code GET /api/v1/sources} returns. Second, a missing <em>required</em> secret is a hard
 * failure: silently sending an unauthenticated request would either 401 confusingly or — worse for
 * an API like GitHub — succeed against a much smaller anonymous rate limit and look like a
 * throughput problem.
 */
@Component
public class SecretResolver {

    private static final Logger log = LoggerFactory.getLogger(SecretResolver.class);

    /** {@code ${env:NAME}} or {@code ${env:NAME:-default}}. */
    private static final Pattern PLACEHOLDER = Pattern.compile("\\$\\{env:([A-Za-z0-9_.\\-]+)(?::-([^}]*))?}");

    private final Environment environment;

    public SecretResolver(Environment environment) {
        this.environment = environment;
    }

    /**
     * Substitutes every placeholder in {@code raw}.
     *
     * @param context description of the field being resolved, used only in error messages
     * @throws SecretNotFoundException if a placeholder has no value and no default
     */
    public String resolve(String raw, String context) {
        if (raw == null || raw.indexOf("${") < 0) {
            return raw;
        }
        Matcher matcher = PLACEHOLDER.matcher(raw);
        StringBuilder out = new StringBuilder();
        while (matcher.find()) {
            String key = matcher.group(1);
            String fallback = matcher.group(2);
            String value = lookup(key);
            if (value == null) {
                if (fallback == null) {
                    throw new SecretNotFoundException(
                            "%s references ${env:%s} but no such environment variable or property is set"
                                    .formatted(context, key));
                }
                log.debug("{}: ${{env:{}}} unset, using declared default", context, key);
                value = fallback;
            }
            matcher.appendReplacement(out, Matcher.quoteReplacement(value));
        }
        matcher.appendTail(out);
        return out.toString();
    }

    private String lookup(String key) {
        String fromEnv = System.getenv(key);
        if (fromEnv != null && !fromEnv.isBlank()) {
            return fromEnv;
        }
        String fromProperties = environment.getProperty(key);
        return fromProperties == null || fromProperties.isBlank() ? null : fromProperties;
    }

    /** Thrown when a definition requires a credential the environment does not supply. */
    public static class SecretNotFoundException extends RuntimeException {
        public SecretNotFoundException(String message) {
            super(message);
        }
    }
}
