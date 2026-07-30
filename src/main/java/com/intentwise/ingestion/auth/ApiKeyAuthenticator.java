package com.intentwise.ingestion.auth;

import com.intentwise.ingestion.http.FetchRequest;
import com.intentwise.ingestion.util.Urls;

/**
 * Attaches an API key, either as a query parameter ({@code ?api_key=…}, NASA's style) or as a
 * custom header ({@code X-API-Key: …}).
 *
 * <p>The query-parameter variant is applied on every page rather than only to the seed URL, since
 * cursor and Link-header pagination can hand back a next-URL that has dropped it.
 */
public class ApiKeyAuthenticator implements Authenticator {

    private final String name;
    private final String value;
    private final boolean inQuery;

    public ApiKeyAuthenticator(String name, String value, boolean inQuery) {
        this.name = name;
        this.value = value;
        this.inQuery = inQuery;
    }

    @Override
    public FetchRequest apply(FetchRequest request) {
        if (inQuery) {
            return request.withUri(Urls.withQueryParam(request.uri(), name, value)).markSensitive(name);
        }
        return request.withHeader(name, value, true);
    }
}
