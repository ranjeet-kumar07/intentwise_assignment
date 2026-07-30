package com.intentwise.ingestion.auth;

import com.intentwise.ingestion.config.SecretResolver;
import com.intentwise.ingestion.config.model.AuthSpec;
import com.intentwise.ingestion.config.model.Enums.CredentialLocation;
import com.intentwise.ingestion.config.model.SourceDefinition;
import com.intentwise.ingestion.http.HttpFetcher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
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

    private static final Logger log = LoggerFactory.getLogger(AuthenticatorFactory.class);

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

            case API_KEY -> optional(def, secrets.resolve(auth.value(), ctx + ".value"),
                    value -> new ApiKeyAuthenticator(auth.name(), value,
                            auth.in() == CredentialLocation.QUERY));

            case BEARER -> optional(def, secrets.resolve(auth.value(), ctx + ".value"),
                    BearerTokenAuthenticator::new);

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

    /**
     * Supports the <em>optional credential</em> pattern.
     *
     * <p>A definition can declare {@code ${env:GITHUB_TOKEN:-}} — a credential reference with an
     * empty default — to mean "authenticate if a token is configured, otherwise go anonymous".
     * Several public APIs work exactly this way: usable without a key, far better with one.
     *
     * <p>Without this, an empty resolved value would produce a literal {@code Authorization:
     * Bearer } header, which upstreams reject with a 401 — turning "no token configured" into a
     * confusing authentication failure rather than a working anonymous run. The distinction from a
     * <em>missing required</em> secret is preserved: a bare {@code ${env:NAME}} with no default
     * still fails loudly in {@link SecretResolver}.
     */
    private Authenticator optional(SourceDefinition def,
                                   String resolved,
                                   java.util.function.Function<String, Authenticator> build) {
        if (resolved == null || resolved.isBlank()) {
            log.info("[{}] no credential configured for {} auth; proceeding anonymously "
                            + "(rate limits are usually much lower without one)",
                    def.name(), def.auth().type().name().toLowerCase());
            return Authenticator.NOOP;
        }
        return build.apply(resolved);
    }

    /** Drops any cached authenticator for a source, so a re-registered definition takes effect. */
    public void invalidate(String sourceName) {
        oauthCache.remove(sourceName);
    }
}
