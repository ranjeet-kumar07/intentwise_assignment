package com.intentwise.ingestion.auth;

import com.intentwise.ingestion.http.FetchRequest;

/**
 * Applies a source's credentials to an outbound request.
 *
 * <p>Implementations are stateless and are given the already-resolved credential values, so no
 * implementation ever touches the environment or the secret store directly.
 *
 * <p>Applied per request rather than once per run, because a token can expire mid-run: a
 * long-paginating source with an OAuth2 credential needs the header rebuilt on page 400, not the
 * one it was handed on page 1.
 */
public interface Authenticator {

    /** @return the request with credentials attached and the credential-bearing fields marked sensitive */
    FetchRequest apply(FetchRequest request);

    /** An authenticator that adds nothing, for public APIs. */
    Authenticator NOOP = request -> request;
}
