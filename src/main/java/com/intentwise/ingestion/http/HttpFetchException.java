package com.intentwise.ingestion.http;

/**
 * A request that could not be completed.
 *
 * <p>{@link #retryable} records whether the failure was transient in principle, distinct from
 * whether retries remain. A run that dies on an exhausted-retries 503 is an upstream outage worth
 * re-running later; a run that dies on a 401 is a config error that will fail identically forever.
 * Only the engine can act on that difference, so the classification has to survive the throw.
 */
public class HttpFetchException extends RuntimeException {

    private final boolean retryable;
    private final Integer status;
    private final int attempts;

    public HttpFetchException(String message, boolean retryable, Integer status, int attempts, Throwable cause) {
        super(message, cause);
        this.retryable = retryable;
        this.status = status;
        this.attempts = attempts;
    }

    public boolean isRetryable() {
        return retryable;
    }

    /** HTTP status of the final attempt, or null when the failure was an IO or timeout error. */
    public Integer status() {
        return status;
    }

    public int attempts() {
        return attempts;
    }
}
