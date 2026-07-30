package com.intentwise.ingestion.auth;

import com.intentwise.ingestion.http.FetchRequest;

import java.nio.charset.StandardCharsets;
import java.util.Base64;

/** Sends RFC 7617 {@code Authorization: Basic <base64(user:pass)>}. */
public class BasicAuthenticator implements Authenticator {

    private final String headerValue;

    public BasicAuthenticator(String username, String password) {
        String credentials = (username == null ? "" : username) + ":" + (password == null ? "" : password);
        this.headerValue = "Basic " + Base64.getEncoder()
                .encodeToString(credentials.getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public FetchRequest apply(FetchRequest request) {
        return request.withHeader("Authorization", headerValue, true);
    }
}
