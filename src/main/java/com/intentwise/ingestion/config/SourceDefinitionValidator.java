package com.intentwise.ingestion.config;

import com.intentwise.ingestion.config.model.PaginationSpec;
import com.intentwise.ingestion.config.model.SourceDefinition;
import com.jayway.jsonpath.JsonPath;
import org.springframework.stereotype.Component;

import java.net.URI;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;

/**
 * Checks that a source definition is internally coherent before it is ever run.
 *
 * <p>Everything here is a mistake that would otherwise surface as a confusing runtime failure —
 * or, worse, as a run that reports success having ingested nothing. Validating a definition at
 * registration time means a bad config is rejected by the API call that submits it, with a message
 * naming the field, instead of by a background run twenty minutes later.
 */
@Component
public class SourceDefinitionValidator {

    /** Used in URLs and as a storage partition key, so keep it to safe characters. */
    private static final Pattern VALID_NAME = Pattern.compile("^[a-z0-9][a-z0-9_-]{1,62}[a-z0-9]$");

    public void validate(SourceDefinition def) {
        List<String> errors = new ArrayList<>();

        validateIdentity(def, errors);
        validateRequest(def, errors);
        validateAuth(def, errors);
        validatePagination(def, errors);
        validateExtraction(def, errors);
        validateIncremental(def, errors);

        if (!errors.isEmpty()) {
            throw new InvalidSourceDefinitionException(def.name(), errors);
        }
    }

    private void validateIdentity(SourceDefinition def, List<String> errors) {
        if (def.name() == null || def.name().isBlank()) {
            errors.add("name is required");
        } else if (!VALID_NAME.matcher(def.name()).matches()) {
            errors.add("name '%s' must be 3-64 chars of lowercase letters, digits, '-' or '_', "
                    .formatted(def.name()) + "starting and ending alphanumeric");
        }
    }

    private void validateRequest(SourceDefinition def, List<String> errors) {
        if (def.request() == null) {
            errors.add("request is required");
            return;
        }
        String baseUrl = def.request().baseUrl();
        if (baseUrl == null || baseUrl.isBlank()) {
            errors.add("request.baseUrl is required");
            return;
        }
        try {
            URI uri = new URI(baseUrl);
            String scheme = uri.getScheme();
            if (scheme == null || !(scheme.equals("http") || scheme.equals("https"))) {
                errors.add("request.baseUrl must be an http(s) URL, got '%s'".formatted(baseUrl));
            }
            if (uri.getHost() == null) {
                errors.add("request.baseUrl has no host: '%s'".formatted(baseUrl));
            }
        } catch (URISyntaxException e) {
            errors.add("request.baseUrl is not a valid URI: %s".formatted(e.getMessage()));
        }
        if (!List.of("GET", "POST", "HEAD").contains(def.request().method())) {
            errors.add("request.method '%s' is not supported (GET, POST, HEAD)".formatted(def.request().method()));
        }
    }

    private void validateAuth(SourceDefinition def, List<String> errors) {
        var auth = def.auth();
        switch (auth.type()) {
            case NONE -> {
            }
            case API_KEY -> {
                if (auth.in() == null) {
                    errors.add("auth.in is required for api_key auth (query or header)");
                }
                if (isBlank(auth.name())) {
                    errors.add("auth.name is required for api_key auth");
                }
                if (isBlank(auth.value())) {
                    errors.add("auth.value is required for api_key auth");
                }
            }
            case BEARER -> {
                if (isBlank(auth.value())) {
                    errors.add("auth.value is required for bearer auth");
                }
            }
            case BASIC -> {
                if (isBlank(auth.username())) {
                    errors.add("auth.username is required for basic auth");
                }
                if (isBlank(auth.password())) {
                    errors.add("auth.password is required for basic auth");
                }
            }
            case OAUTH2_CLIENT_CREDENTIALS -> {
                if (isBlank(auth.tokenUrl())) {
                    errors.add("auth.tokenUrl is required for oauth2_client_credentials auth");
                }
                if (isBlank(auth.clientId())) {
                    errors.add("auth.clientId is required for oauth2_client_credentials auth");
                }
                if (isBlank(auth.clientSecret())) {
                    errors.add("auth.clientSecret is required for oauth2_client_credentials auth");
                }
            }
        }
    }

    private void validatePagination(SourceDefinition def, List<String> errors) {
        PaginationSpec p = def.pagination();
        switch (p.type()) {
            case NONE, LINK_HEADER -> {
            }
            case PAGE_NUMBER -> {
                if (isBlank(p.pageParam())) {
                    errors.add("pagination.pageParam is required for page_number pagination");
                }
                checkPath(p.totalPagesPath(), "pagination.totalPagesPath", errors);
            }
            case OFFSET_LIMIT -> {
                if (isBlank(p.offsetParam())) {
                    errors.add("pagination.offsetParam is required for offset_limit pagination");
                }
                if (p.pageSize() == null || p.pageSize() < 1) {
                    errors.add("pagination.pageSize must be a positive integer for offset_limit pagination");
                }
                checkPath(p.totalCountPath(), "pagination.totalCountPath", errors);
            }
            case CURSOR -> {
                if (isBlank(p.nextPath())) {
                    errors.add("pagination.nextPath is required for cursor pagination");
                }
                checkPath(p.nextPath(), "pagination.nextPath", errors);
            }
        }
        if (p.maxPages() != null && p.maxPages() > 10_000) {
            errors.add("pagination.maxPages of %d is implausibly high; cap it or split the source"
                    .formatted(p.maxPages()));
        }
    }

    private void validateExtraction(SourceDefinition def, List<String> errors) {
        var e = def.extraction();
        checkPath(e.recordsPath(), "extraction.recordsPath", errors);
        checkPath(e.idPath(), "extraction.idPath", errors);
        checkPath(e.timestampPath(), "extraction.timestampPath", errors);
        if (e.idPath() != null && !e.idFields().isEmpty()) {
            errors.add("extraction.idPath and extraction.idFields are mutually exclusive");
        }
    }

    private void validateIncremental(SourceDefinition def, List<String> errors) {
        var inc = def.incremental();
        if (!inc.enabled()) {
            return;
        }
        if (isBlank(inc.cursorParam())) {
            errors.add("incremental.cursorParam is required when incremental.mode is not 'none'");
        }
        if (isBlank(def.extraction().timestampPath())) {
            errors.add("extraction.timestampPath is required when incremental.mode is 'timestamp' — "
                    + "without it there is nothing to advance the watermark with");
        }
        if (inc.overlap() != null) {
            try {
                java.time.Duration.parse(inc.overlap());
            } catch (Exception ex) {
                errors.add("incremental.overlap '%s' is not an ISO-8601 duration (e.g. PT1H)".formatted(inc.overlap()));
            }
        }
    }

    private void checkPath(String path, String field, List<String> errors) {
        if (isBlank(path)) {
            return;
        }
        try {
            JsonPath.compile(path);
        } catch (Exception e) {
            errors.add("%s '%s' is not a valid JSONPath: %s".formatted(field, path, e.getMessage()));
        }
    }

    private boolean isBlank(String s) {
        return s == null || s.isBlank();
    }

    /** Thrown when a definition cannot possibly work; carries every problem found, not just the first. */
    public static class InvalidSourceDefinitionException extends RuntimeException {
        private final List<String> errors;

        public InvalidSourceDefinitionException(String name, List<String> errors) {
            super("Source definition '%s' is invalid: %s".formatted(name, String.join("; ", errors)));
            this.errors = List.copyOf(errors);
        }

        public List<String> errors() {
            return errors;
        }
    }
}
