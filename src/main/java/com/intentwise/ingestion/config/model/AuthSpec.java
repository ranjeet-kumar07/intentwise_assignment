package com.intentwise.ingestion.config.model;

import com.intentwise.ingestion.config.model.Enums.AuthType;
import com.intentwise.ingestion.config.model.Enums.CredentialLocation;

import java.util.Map;

/**
 * How to authenticate against a source.
 *
 * <p>Credential-bearing fields hold <em>references</em> such as {@code ${env:GITHUB_TOKEN}} rather
 * than literals. They are resolved at run time by {@code SecretResolver}, which keeps real secrets
 * out of the YAML that lives in git and out of the JSON returned by {@code GET /api/v1/sources}.
 *
 * @param type            credential scheme
 * @param in              for {@link AuthType#API_KEY}, whether the key goes in the query or a header
 * @param name            for {@link AuthType#API_KEY}, the parameter or header name
 * @param value           the credential reference (API key, bearer token)
 * @param username        for {@link AuthType#BASIC}
 * @param password        for {@link AuthType#BASIC}
 * @param tokenUrl        for {@link AuthType#OAUTH2_CLIENT_CREDENTIALS}
 * @param clientId        for {@link AuthType#OAUTH2_CLIENT_CREDENTIALS}
 * @param clientSecret    for {@link AuthType#OAUTH2_CLIENT_CREDENTIALS}
 * @param scope           optional OAuth2 scope
 * @param extraTokenParams additional form parameters for the token request
 */
public record AuthSpec(
        AuthType type,
        CredentialLocation in,
        String name,
        String value,
        String username,
        String password,
        String tokenUrl,
        String clientId,
        String clientSecret,
        String scope,
        Map<String, String> extraTokenParams) {

    public static final AuthSpec NONE =
            new AuthSpec(AuthType.NONE, null, null, null, null, null, null, null, null, null, null);

    public AuthSpec {
        type = type == null ? AuthType.NONE : type;
        extraTokenParams = extraTokenParams == null ? Map.of() : Map.copyOf(extraTokenParams);
    }
}
