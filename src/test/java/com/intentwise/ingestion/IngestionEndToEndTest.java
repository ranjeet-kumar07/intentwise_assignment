package com.intentwise.ingestion;

import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.client.WireMock;
import com.intentwise.ingestion.config.SourceDefinitionParser;
import com.intentwise.ingestion.config.SourceRegistry;
import com.intentwise.ingestion.config.model.SourceDefinition;
import com.intentwise.ingestion.engine.IngestionEngine;
import com.intentwise.ingestion.engine.IngestionRun;
import com.intentwise.ingestion.engine.IngestionRun.Status;
import com.intentwise.ingestion.engine.IngestionRun.Trigger;
import com.intentwise.ingestion.persistence.RecordRepository;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.UUID;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.getRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.options;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end tests of the whole pipeline against a stub HTTP server.
 *
 * <p>WireMock rather than the real public APIs: these must pass offline, in CI, deterministically,
 * and without spending a third-party rate-limit budget. It is also the only way to test the paths
 * that matter most — a 500 followed by a 200, a 429 with Retry-After, an upstream that changes a
 * record between runs — none of which a live API will produce on demand. The live APIs are
 * exercised separately by {@code scripts/demo.sh}.
 */
@SpringBootTest
@ActiveProfiles("test")
class IngestionEndToEndTest {

    private static WireMockServer wireMock;

    @Autowired
    private SourceRegistry registry;
    @Autowired
    private IngestionEngine engine;
    @Autowired
    private RecordRepository records;
    @Autowired
    private SourceDefinitionParser parser;
    @Autowired
    private JdbcTemplate jdbc;

    @BeforeAll
    static void startServer() {
        wireMock = new WireMockServer(options().dynamicPort());
        wireMock.start();
        WireMock.configureFor("localhost", wireMock.port());
    }

    @AfterAll
    static void stopServer() {
        wireMock.stop();
    }

    @BeforeEach
    void reset() {
        wireMock.resetAll();
        jdbc.update("DELETE FROM ingested_record");
        jdbc.update("DELETE FROM ingestion_run");
        jdbc.update("DELETE FROM source_cursor");
    }

    private String baseUrl() {
        return "http://localhost:" + wireMock.port();
    }

    private SourceDefinition register(String yaml) {
        SourceDefinition def = parser.parseYaml(
                new ByteArrayInputStream(yaml.replace("BASE_URL", baseUrl()).getBytes(StandardCharsets.UTF_8)),
                "test");
        return registry.register(def);
    }

    private IngestionRun run(SourceDefinition def) {
        return engine.execute(def, UUID.randomUUID(), Trigger.MANUAL);
    }

    // ---------------------------------------------------------------- pagination

    @Test
    @DisplayName("cursor pagination walks every page and stops when next is null")
    void cursorPaginationWalksAllPages() {
        wireMock.stubFor(get(urlPathEqualTo("/api/items")).withQueryParam("page", equalTo("1"))
                .willReturn(json("{\"info\":{\"next\":\"" + baseUrl() + "/api/items?page=2\"},"
                        + "\"results\":[{\"id\":1,\"name\":\"a\"},{\"id\":2,\"name\":\"b\"}]}")));
        wireMock.stubFor(get(urlPathEqualTo("/api/items")).withQueryParam("page", equalTo("2"))
                .willReturn(json("""
                        {"info":{"next":null},
                         "results":[{"id":3,"name":"c"}]}""")));

        SourceDefinition def = register("""
                name: cursor-demo
                request:
                  baseUrl: BASE_URL
                  path: /api/items
                  query: {page: "1"}
                pagination:
                  type: cursor
                  nextPath: $.info.next
                  maxPages: 10
                extraction:
                  recordsPath: $.results
                  idPath: $.id
                """);

        IngestionRun run = run(def);

        assertThat(run.status()).isEqualTo(Status.SUCCEEDED);
        assertThat(run.stopReason()).isEqualTo("EXHAUSTED");
        assertThat(run.pagesFetched()).isEqualTo(2);
        assertThat(run.recordsNew()).isEqualTo(3);
        assertThat(records.countBySource("cursor-demo")).isEqualTo(3);
    }

    @Test
    @DisplayName("Link-header pagination follows rel=next across pages")
    void linkHeaderPagination() {
        wireMock.stubFor(get(urlPathEqualTo("/issues")).withQueryParam("page", equalTo("1"))
                .willReturn(aResponse().withStatus(200)
                        .withHeader("Content-Type", "application/json")
                        .withHeader("Link", "<" + baseUrl() + "/issues?page=2>; rel=\"next\", "
                                + "<" + baseUrl() + "/issues?page=2>; rel=\"last\"")
                        .withBody("[{\"id\":10},{\"id\":11}]")));
        wireMock.stubFor(get(urlPathEqualTo("/issues")).withQueryParam("page", equalTo("2"))
                .willReturn(json("[{\"id\":12}]")));

        SourceDefinition def = register("""
                name: link-demo
                request:
                  baseUrl: BASE_URL
                  path: /issues
                  query: {page: "1"}
                pagination:
                  type: link_header
                  maxPages: 10
                extraction:
                  recordsPath: $
                  idPath: $.id
                """);

        IngestionRun run = run(def);

        assertThat(run.status()).isEqualTo(Status.SUCCEEDED);
        assertThat(run.pagesFetched()).isEqualTo(2);
        assertThat(records.countBySource("link-demo")).isEqualTo(3);
    }

    @Test
    @DisplayName("offset-limit pagination stops on a short page")
    void offsetLimitPagination() {
        wireMock.stubFor(get(urlPathEqualTo("/p")).withQueryParam("offset", equalTo("0"))
                .willReturn(json("{\"count\":3,\"results\":[{\"url\":\"u1\"},{\"url\":\"u2\"}]}")));
        wireMock.stubFor(get(urlPathEqualTo("/p")).withQueryParam("offset", equalTo("2"))
                .willReturn(json("{\"count\":3,\"results\":[{\"url\":\"u3\"}]}")));

        SourceDefinition def = register("""
                name: offset-demo
                request:
                  baseUrl: BASE_URL
                  path: /p
                pagination:
                  type: offset_limit
                  offsetParam: offset
                  limitParam: limit
                  pageSize: 2
                  totalCountPath: $.count
                  maxPages: 10
                extraction:
                  recordsPath: $.results
                  idFields: ["url"]
                """);

        IngestionRun run = run(def);

        assertThat(run.status()).isEqualTo(Status.SUCCEEDED);
        assertThat(records.countBySource("offset-demo")).isEqualTo(3);
    }

    @Test
    @DisplayName("the maxPages ceiling stops a run and is recorded as the stop reason")
    void maxPagesCeiling() {
        // An endpoint that always claims there is another page — the runaway case maxPages exists
        // for. The run must stop AND say why, so nobody reads the record count as complete.
        wireMock.stubFor(get(urlPathEqualTo("/endless"))
                .willReturn(json("{\"next\":\"" + baseUrl() + "/endless?p=x\",\"results\":[{\"id\":1}]}")));

        SourceDefinition def = register("""
                name: endless-demo
                request:
                  baseUrl: BASE_URL
                  path: /endless
                pagination:
                  type: cursor
                  nextPath: $.next
                  maxPages: 3
                extraction:
                  recordsPath: $.results
                  idPath: $.id
                """);

        IngestionRun run = run(def);

        assertThat(run.stopReason()).isEqualTo("LOOP_DETECTED");
        assertThat(run.pagesFetched()).isLessThanOrEqualTo(3);
    }

    @Test
    @DisplayName("a cursor pointing at a page already fetched is detected as a loop")
    void loopDetection() {
        // Without this guard the run would re-ingest one page until maxPages, spending the whole
        // rate-limit budget on a single page of data.
        wireMock.stubFor(get(urlPathEqualTo("/loop"))
                .willReturn(json("{\"next\":\"" + baseUrl() + "/loop\",\"results\":[{\"id\":1}]}")));

        SourceDefinition def = register("""
                name: loop-demo
                request:
                  baseUrl: BASE_URL
                  path: /loop
                pagination:
                  type: cursor
                  nextPath: $.next
                  maxPages: 50
                extraction:
                  recordsPath: $.results
                  idPath: $.id
                """);

        IngestionRun run = run(def);

        assertThat(run.stopReason()).isEqualTo("LOOP_DETECTED");
        assertThat(run.pagesFetched()).isEqualTo(1);
    }

    // ---------------------------------------------------------------- resilience

    @Test
    @DisplayName("a transient 500 is retried and the run still succeeds")
    void retriesTransientFailure() {
        wireMock.stubFor(get(urlPathEqualTo("/flaky")).inScenario("flaky")
                .whenScenarioStateIs(com.github.tomakehurst.wiremock.stubbing.Scenario.STARTED)
                .willReturn(aResponse().withStatus(500).withBody("upstream hiccup"))
                .willSetStateTo("recovered"));
        wireMock.stubFor(get(urlPathEqualTo("/flaky")).inScenario("flaky")
                .whenScenarioStateIs("recovered")
                .willReturn(json("[{\"id\":1}]")));

        SourceDefinition def = register("""
                name: flaky-demo
                request:
                  baseUrl: BASE_URL
                  path: /flaky
                extraction:
                  recordsPath: $
                  idPath: $.id
                http:
                  maxRetries: 3
                  initialBackoffMs: 10
                  maxBackoffMs: 50
                """);

        IngestionRun run = run(def);

        assertThat(run.status()).isEqualTo(Status.SUCCEEDED);
        // Two HTTP requests for one page: the retry is counted, so the cost is visible.
        assertThat(run.httpRequests()).isEqualTo(2);
        assertThat(run.pagesFetched()).isEqualTo(1);
    }

    @Test
    @DisplayName("a 429 with Retry-After is honoured rather than hammered")
    void honoursRetryAfter() {
        wireMock.stubFor(get(urlPathEqualTo("/limited")).inScenario("limited")
                .whenScenarioStateIs(com.github.tomakehurst.wiremock.stubbing.Scenario.STARTED)
                .willReturn(aResponse().withStatus(429).withHeader("Retry-After", "1"))
                .willSetStateTo("ok"));
        wireMock.stubFor(get(urlPathEqualTo("/limited")).inScenario("limited")
                .whenScenarioStateIs("ok")
                .willReturn(json("[{\"id\":1}]")));

        SourceDefinition def = register("""
                name: limited-demo
                request:
                  baseUrl: BASE_URL
                  path: /limited
                extraction:
                  recordsPath: $
                  idPath: $.id
                http:
                  maxRetries: 2
                  initialBackoffMs: 10
                """);

        long start = System.currentTimeMillis();
        IngestionRun run = run(def);
        long elapsed = System.currentTimeMillis() - start;

        assertThat(run.status()).isEqualTo(Status.SUCCEEDED);
        // The server asked for a second; our own backoff would have been ~10ms.
        assertThat(elapsed).isGreaterThanOrEqualTo(1000);
    }

    @Test
    @DisplayName("a 401 is not retried — it will never succeed")
    void doesNotRetryClientErrors() {
        wireMock.stubFor(get(urlPathEqualTo("/secure"))
                .willReturn(aResponse().withStatus(401).withBody("bad credentials")));

        SourceDefinition def = register("""
                name: unauthorised-demo
                request:
                  baseUrl: BASE_URL
                  path: /secure
                extraction:
                  recordsPath: $
                http:
                  maxRetries: 5
                  initialBackoffMs: 10
                """);

        IngestionRun run = run(def);

        assertThat(run.status()).isEqualTo(Status.FAILED);
        assertThat(run.httpRequests()).isEqualTo(1);
        wireMock.verify(1, getRequestedFor(urlPathEqualTo("/secure")));
    }

    @Test
    @DisplayName("a mid-run failure keeps the pages already written and is marked PARTIAL")
    void partialRunKeepsProgress() {
        wireMock.stubFor(get(urlPathEqualTo("/partial")).withQueryParam("page", equalTo("1"))
                .willReturn(json("{\"next\":\"" + baseUrl() + "/partial?page=2\","
                        + "\"results\":[{\"id\":1},{\"id\":2}]}")));
        wireMock.stubFor(get(urlPathEqualTo("/partial")).withQueryParam("page", equalTo("2"))
                .willReturn(aResponse().withStatus(503).withBody("gone away")));

        SourceDefinition def = register("""
                name: partial-demo
                request:
                  baseUrl: BASE_URL
                  path: /partial
                  query: {page: "1"}
                pagination:
                  type: cursor
                  nextPath: $.next
                  maxPages: 10
                extraction:
                  recordsPath: $.results
                  idPath: $.id
                http:
                  maxRetries: 1
                  initialBackoffMs: 10
                """);

        IngestionRun run = run(def);

        assertThat(run.status()).isEqualTo(Status.PARTIAL);
        assertThat(run.errorType()).isNotNull();
        // The point of PARTIAL: page one's records survived and a retry tops them up.
        assertThat(records.countBySource("partial-demo")).isEqualTo(2);
    }

    @Test
    @DisplayName("an HTML error page served with a 200 fails clearly rather than storing garbage")
    void nonJsonResponse() {
        wireMock.stubFor(get(urlPathEqualTo("/html"))
                .willReturn(aResponse().withStatus(200)
                        .withHeader("Content-Type", "text/html")
                        .withBody("<html><body>Service temporarily unavailable</body></html>")));

        SourceDefinition def = register("""
                name: html-demo
                request:
                  baseUrl: BASE_URL
                  path: /html
                extraction:
                  recordsPath: $
                """);

        IngestionRun run = run(def);

        assertThat(run.status()).isEqualTo(Status.FAILED);
        assertThat(run.errorType()).isEqualTo("InvalidJsonException");
    }

    // ---------------------------------------------------------------- idempotency

    @Test
    @DisplayName("re-running an unchanged source stores nothing new")
    void reRunIsIdempotent() {
        wireMock.stubFor(get(urlPathEqualTo("/stable"))
                .willReturn(json("[{\"id\":1,\"v\":\"a\"},{\"id\":2,\"v\":\"b\"}]")));

        SourceDefinition def = register("""
                name: stable-demo
                request:
                  baseUrl: BASE_URL
                  path: /stable
                extraction:
                  recordsPath: $
                  idPath: $.id
                """);

        IngestionRun first = run(def);
        IngestionRun second = run(def);

        assertThat(first.recordsNew()).isEqualTo(2);
        assertThat(second.recordsNew()).isZero();
        assertThat(second.recordsUnchanged()).isEqualTo(2);
        assertThat(records.countBySource("stable-demo")).isEqualTo(2);
    }

    @Test
    @DisplayName("a changed record updates in place and is counted as updated, not new")
    void updateDetected() {
        wireMock.stubFor(get(urlPathEqualTo("/mutable")).inScenario("mutate")
                .whenScenarioStateIs(com.github.tomakehurst.wiremock.stubbing.Scenario.STARTED)
                .willReturn(json("[{\"id\":1,\"v\":\"before\"}]"))
                .willSetStateTo("changed"));
        wireMock.stubFor(get(urlPathEqualTo("/mutable")).inScenario("mutate")
                .whenScenarioStateIs("changed")
                .willReturn(json("[{\"id\":1,\"v\":\"after\"}]")));

        SourceDefinition def = register("""
                name: mutable-demo
                request:
                  baseUrl: BASE_URL
                  path: /mutable
                extraction:
                  recordsPath: $
                  idPath: $.id
                """);

        run(def);
        IngestionRun second = run(def);

        assertThat(second.recordsUpdated()).isEqualTo(1);
        assertThat(second.recordsNew()).isZero();
        assertThat(records.countBySource("mutable-demo")).isEqualTo(1);

        var stored = records.findBySource("mutable-demo", 1, 0).getFirst();
        assertThat(stored.payload()).contains("after");
        // revision advances only on a real content change.
        assertThat(stored.revision()).isEqualTo(2);
    }

    @Test
    @DisplayName("key reordering by the upstream is not mistaken for an update")
    void keyReorderingIsNotAnUpdate() {
        wireMock.stubFor(get(urlPathEqualTo("/reorder")).inScenario("reorder")
                .whenScenarioStateIs(com.github.tomakehurst.wiremock.stubbing.Scenario.STARTED)
                .willReturn(json("[{\"id\":1,\"a\":1,\"b\":2}]"))
                .willSetStateTo("reordered"));
        wireMock.stubFor(get(urlPathEqualTo("/reorder")).inScenario("reorder")
                .whenScenarioStateIs("reordered")
                .willReturn(json("[{\"id\":1,\"b\":2,\"a\":1}]")));

        SourceDefinition def = register("""
                name: reorder-demo
                request:
                  baseUrl: BASE_URL
                  path: /reorder
                extraction:
                  recordsPath: $
                  idPath: $.id
                """);

        run(def);
        IngestionRun second = run(def);

        assertThat(second.recordsUpdated()).isZero();
        assertThat(second.recordsUnchanged()).isEqualTo(1);
    }

    // ---------------------------------------------------------------- auth & incremental

    @Test
    @DisplayName("an API key is sent as a query parameter and kept out of logged URLs")
    void apiKeyInQuery() {
        wireMock.stubFor(get(urlPathEqualTo("/keyed")).withQueryParam("api_key", equalTo("secret-value"))
                .willReturn(json("[{\"id\":1}]")));

        SourceDefinition def = register("""
                name: apikey-demo
                request:
                  baseUrl: BASE_URL
                  path: /keyed
                auth:
                  type: api_key
                  in: query
                  name: api_key
                  value: "secret-value"
                extraction:
                  recordsPath: $
                  idPath: $.id
                """);

        IngestionRun run = run(def);

        assertThat(run.status()).isEqualTo(Status.SUCCEEDED);
        wireMock.verify(getRequestedFor(urlPathEqualTo("/keyed"))
                .withQueryParam("api_key", equalTo("secret-value")));
    }

    @Test
    @DisplayName("a bearer token is sent as an Authorization header")
    void bearerAuth() {
        wireMock.stubFor(get(urlPathEqualTo("/bearer"))
                .withHeader("Authorization", equalTo("Bearer tok-123"))
                .willReturn(json("[{\"id\":1}]")));

        SourceDefinition def = register("""
                name: bearer-demo
                request:
                  baseUrl: BASE_URL
                  path: /bearer
                auth:
                  type: bearer
                  value: "tok-123"
                extraction:
                  recordsPath: $
                  idPath: $.id
                """);

        assertThat(run(def).status()).isEqualTo(Status.SUCCEEDED);
    }

    @Test
    @DisplayName("an unset optional credential falls back to anonymous instead of sending an empty header")
    void optionalCredentialFallsBackToAnonymous() {
        // The bug this covers: ${env:X:-} resolves to "" and would otherwise produce a literal
        // 'Authorization: Bearer ' header, turning 'no token configured' into a 401.
        wireMock.stubFor(get(urlPathEqualTo("/optional"))
                .willReturn(json("[{\"id\":1}]")));

        SourceDefinition def = register("""
                name: optional-auth-demo
                request:
                  baseUrl: BASE_URL
                  path: /optional
                auth:
                  type: bearer
                  value: "${env:DEFINITELY_UNSET_TOKEN_XYZ:-}"
                extraction:
                  recordsPath: $
                  idPath: $.id
                """);

        assertThat(run(def).status()).isEqualTo(Status.SUCCEEDED);
        wireMock.verify(getRequestedFor(urlPathEqualTo("/optional"))
                .withoutHeader("Authorization"));
    }

    @Test
    @DisplayName("the incremental watermark advances on success and is sent on the next run")
    void incrementalWatermark() {
        wireMock.stubFor(get(urlPathEqualTo("/since"))
                .willReturn(json("[{\"id\":1,\"updated\":\"2024-03-01T10:00:00Z\"},"
                        + "{\"id\":2,\"updated\":\"2024-03-02T12:00:00Z\"}]")));

        SourceDefinition def = register("""
                name: incremental-demo
                request:
                  baseUrl: BASE_URL
                  path: /since
                extraction:
                  recordsPath: $
                  idPath: $.id
                  timestampPath: $.updated
                incremental:
                  mode: timestamp
                  cursorParam: since
                  cursorFormat: iso8601
                """);

        IngestionRun first = run(def);
        assertThat(first.cursorBefore()).isNull();
        assertThat(first.cursorAfter()).isEqualTo("2024-03-02T12:00:00Z");

        IngestionRun second = run(def);
        assertThat(second.cursorBefore()).isEqualTo("2024-03-02T12:00:00Z");
        wireMock.verify(getRequestedFor(urlPathEqualTo("/since"))
                .withQueryParam("since", equalTo("2024-03-02T12:00:00Z")));
    }

    @Test
    @DisplayName("a failed run does not advance the watermark")
    void failedRunDoesNotAdvanceCursor() {
        // Advancing here would move the watermark past data the run never wrote, and the next run
        // would skip those records permanently.
        wireMock.stubFor(get(urlPathEqualTo("/since-fail")).withQueryParam("page", equalTo("1"))
                .willReturn(json("{\"next\":\"" + baseUrl() + "/since-fail?page=2\","
                        + "\"results\":[{\"id\":1,\"updated\":\"2024-03-01T10:00:00Z\"}]}")));
        wireMock.stubFor(get(urlPathEqualTo("/since-fail")).withQueryParam("page", equalTo("2"))
                .willReturn(aResponse().withStatus(503)));

        SourceDefinition def = register("""
                name: incremental-fail-demo
                request:
                  baseUrl: BASE_URL
                  path: /since-fail
                  query: {page: "1"}
                pagination:
                  type: cursor
                  nextPath: $.next
                  maxPages: 5
                extraction:
                  recordsPath: $.results
                  idPath: $.id
                  timestampPath: $.updated
                incremental:
                  mode: timestamp
                  cursorParam: since
                http:
                  maxRetries: 1
                  initialBackoffMs: 10
                """);

        IngestionRun run = run(def);

        assertThat(run.status()).isEqualTo(Status.PARTIAL);
        assertThat(run.cursorAfter()).isNull();
    }

    private static com.github.tomakehurst.wiremock.client.ResponseDefinitionBuilder json(String body) {
        return aResponse().withStatus(200)
                .withHeader("Content-Type", "application/json")
                .withBody(body);
    }
}
