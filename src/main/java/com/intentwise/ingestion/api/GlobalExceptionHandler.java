package com.intentwise.ingestion.api;

import com.intentwise.ingestion.api.dto.Dtos.ApiError;
import com.intentwise.ingestion.config.SecretResolver.SecretNotFoundException;
import com.intentwise.ingestion.config.SourceDefinitionParser.ParseException;
import com.intentwise.ingestion.config.SourceDefinitionValidator.InvalidSourceDefinitionException;
import com.intentwise.ingestion.config.SourceRegistry.UnknownSourceException;
import com.intentwise.ingestion.engine.IngestionService.QueueFullException;
import com.intentwise.ingestion.engine.IngestionService.SourceBusyException;
import com.intentwise.ingestion.extract.RecordExtractor.ExtractionException;
import com.intentwise.ingestion.http.HttpFetchException;
import com.intentwise.ingestion.util.Json.InvalidJsonException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.util.List;

/**
 * Maps domain failures onto HTTP status codes.
 *
 * <p>The mapping is chosen so a client can act on the status alone. In particular, a bad source
 * definition is a 400 rather than a 500: the caller sent something wrong and can fix it, and
 * returning 500 would tell them to retry an identical request that will fail identically forever.
 */
@RestControllerAdvice
public class GlobalExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);

    @ExceptionHandler(UnknownSourceException.class)
    public ResponseEntity<ApiError> unknownSource(UnknownSourceException e) {
        return build(HttpStatus.NOT_FOUND, "source_not_found", e.getMessage(), null);
    }

    @ExceptionHandler(InvalidSourceDefinitionException.class)
    public ResponseEntity<ApiError> invalidDefinition(InvalidSourceDefinitionException e) {
        return build(HttpStatus.BAD_REQUEST, "invalid_source_definition",
                "The source definition is not valid", e.errors());
    }

    @ExceptionHandler(ParseException.class)
    public ResponseEntity<ApiError> parseFailure(ParseException e) {
        return build(HttpStatus.BAD_REQUEST, "malformed_definition", e.getMessage(), null);
    }

    /**
     * 409, not 429: the caller is not being rate limited, they are colliding with work already in
     * flight. Retrying the same request later is correct, which is what 409 communicates.
     */
    @ExceptionHandler(SourceBusyException.class)
    public ResponseEntity<ApiError> busy(SourceBusyException e) {
        return build(HttpStatus.CONFLICT, "source_busy", e.getMessage(), null);
    }

    @ExceptionHandler(QueueFullException.class)
    public ResponseEntity<ApiError> queueFull(QueueFullException e) {
        return build(HttpStatus.TOO_MANY_REQUESTS, "queue_full", e.getMessage(), null);
    }

    /** A missing credential is a deployment problem, so it is reported as one rather than as a 500. */
    @ExceptionHandler(SecretNotFoundException.class)
    public ResponseEntity<ApiError> missingSecret(SecretNotFoundException e) {
        return build(HttpStatus.FAILED_DEPENDENCY, "missing_credential", e.getMessage(), null);
    }

    /**
     * 502: the failure is upstream, not here. Distinguishing it matters because the fix is to look
     * at the third-party API, not at this service's logs.
     */
    @ExceptionHandler(HttpFetchException.class)
    public ResponseEntity<ApiError> upstreamFailure(HttpFetchException e) {
        return build(HttpStatus.BAD_GATEWAY, "upstream_error", e.getMessage(),
                List.of("retryable=" + e.isRetryable(), "attempts=" + e.attempts()));
    }

    @ExceptionHandler({ExtractionException.class, InvalidJsonException.class})
    public ResponseEntity<ApiError> extractionFailure(RuntimeException e) {
        return build(HttpStatus.UNPROCESSABLE_ENTITY, "extraction_failed", e.getMessage(), null);
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<ApiError> badRequest(IllegalArgumentException e) {
        return build(HttpStatus.BAD_REQUEST, "bad_request", e.getMessage(), null);
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<ApiError> unexpected(Exception e) {
        // Logged with the stack trace, but the response carries only the type: an unexpected
        // exception's message can contain internals a caller has no business seeing.
        log.error("Unhandled exception serving request", e);
        return build(HttpStatus.INTERNAL_SERVER_ERROR, "internal_error",
                "Unexpected " + e.getClass().getSimpleName() + "; see server logs", null);
    }

    private ResponseEntity<ApiError> build(HttpStatus status, String code, String message, List<String> details) {
        return ResponseEntity.status(status).body(ApiError.of(code, message, details));
    }
}
