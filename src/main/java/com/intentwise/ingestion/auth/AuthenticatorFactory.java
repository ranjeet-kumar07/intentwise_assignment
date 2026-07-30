package com.intentwise.ingestion.auth;

import com.intentwise.ingestion.config.SecretResolver;
import com.intentwise.ingestion.config.model.AuthSpec;
import com.intentwise.ingestion.config.model.Enums.CredentialLocation;
import com.intentwise.ingestion.config.model.SourceDefinition;
import com.intentwise.ingestion.http.HttpFetcher;
import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Builds the {@link Authenticator} a source's config asks for, resolving credential references as
 * it goes.
 *
 * <p>Most authenticators are cheap and stateless and are rebuilt per run. The OAuth2 one is not: it
 * holds a cached token, so it is memoised per source. Rebuilding it each run would fetch a fresh
 * token every time and, on a source ingested on a short schedule, could plausibly exhaust the
 * token endpoint's own rate limit.
 */
@Component
public class AuthenticatorFactory {

    private final SecretResolver secrets;
    private final HttpFetcher fetcher;
    private final Map<String, OAuth2ClientCredentialsAuthenticator> oauthCache = new ConcurrentHashMap<>();

    public AuthenticatorFactory(SecretResolver secrets, HttpFetcher fetcher) {
        this.secrets = secrets;
        this.fetcher = fetcher;
    }

    public Authenticator create(SourceDefinition def) {
        AuthSpec auth = def.auth();
        String ctx = "source '%s' auth".formatted(def.name());

        return switch (auth.type()) {
            case NONE -> Authenticator.NOOP;

            case API_KEY -> new ApiKeyAuthenticator(
                    auth.name(),
                    secrets.resolve(auth.value(), ctx + ".value"),
                    auth.in() == CredentialLocation.QUERY);

            case BEARER -> new BearerTokenAuthenticator(
                    secrets.resolve(auth.value(), ctx + ".value"));

            case BASIC -> new BasicAuthenticator(
                    secrets.resolve(auth.username(), ctx + ".username"),
                    secrets.resolve(auth.password(), ctx + ".password"));

            case OAUTH2_CLIENT_CREDENTIALS -> oauthCache.computeIfAbsent(def.name(), key -> {
                Map<String, String> extra = new LinkedHashMap<>();
                auth.extraTokenParams().forEach((k, v) ->
                        extra.put(k, secrets.resolve(v, ctx + ".extraTokenParams." + k)));
                return new OAuth2ClientCredentialsAuthenticator(
                        fetcher,
                        def.http(),
                        def.name(),
                        secrets.resolve(auth.tokenUrl(), ctx + ".tokenUrl"),
                        secrets.resolve(auth.clientId(), ctx + ".clientId"),
                        secrets.resolve(auth.clientSecret(), ctx + ".clientSecret"),
                        secrets.resolve(auth.scope(), ctx + ".scope"),
                        extra);
            });
        };
    }

    /** Drops any cached authenticator for a source, so a re-registered definition takes effect. */
    public void invalidate(String sourceName) {
        oauthCache.remove(sourceName);
    }
}
