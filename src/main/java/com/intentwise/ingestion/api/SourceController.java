package com.intentwise.ingestion.api;

import com.intentwise.ingestion.api.dto.Dtos.Page;
import com.intentwise.ingestion.api.dto.Dtos.RecordView;
import com.intentwise.ingestion.api.dto.Dtos.SourceSummary;
import com.intentwise.ingestion.api.dto.Dtos.TriggerAccepted;
import com.intentwise.ingestion.auth.AuthenticatorFactory;
import com.intentwise.ingestion.config.SourceDefinitionParser;
import com.intentwise.ingestion.config.SourceRegistry;
import com.intentwise.ingestion.config.model.SourceDefinition;
import com.intentwise.ingestion.engine.IngestionRun;
import com.intentwise.ingestion.engine.IngestionRun.Trigger;
import com.intentwise.ingestion.engine.IngestionService;
import com.intentwise.ingestion.persistence.CursorRepository;
import com.intentwise.ingestion.persistence.IngestionRunRepository;
import com.intentwise.ingestion.persistence.RecordRepository;
import com.intentwise.ingestion.util.Json;
import com.jayway.jsonpath.DocumentContext;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Register sources, trigger ingestion, and inspect what was stored.
 *
 * <p>Sources can be submitted as JSON or as YAML — the same YAML that ships on the classpath. That
 * matters more than it sounds: it means an operator can copy a working built-in definition, change
 * two fields, and POST it, without hand-translating between two formats.
 */
@RestController
@RequestMapping("/api/v1/sources")
@Tag(name = "Sources", description = "Register data sources and trigger ingestion")
public class SourceController {

    private final SourceRegistry registry;
    private final IngestionService ingestion;
    private final SourceDefinitionParser parser;
    private final RecordRepository records;
    private final IngestionRunRepository runs;
    private final CursorRepository cursors;
    private final AuthenticatorFactory authenticators;

    public SourceController(SourceRegistry registry,
                            IngestionService ingestion,
                            SourceDefinitionParser parser,
                            RecordRepository records,
                            IngestionRunRepository runs,
                            CursorRepository cursors,
                            AuthenticatorFactory authenticators) {
        this.registry = registry;
        this.ingestion = ingestion;
        this.parser = parser;
        this.records = records;
        this.runs = runs;
        this.cursors = cursors;
        this.authenticators = authenticators;
    }

    @GetMapping
    @Operation(summary = "List registered sources with their last run and stored record count")
    public List<SourceSummary> list() {
        return registry.list().stream().map(this::summarise).toList();
    }

    @GetMapping("/{name}")
    @Operation(summary = "Show one source")
    public SourceSummary get(@PathVariable String name) {
        return summarise(registry.require(name));
    }

    /**
     * Returns the full definition, credentials still in {@code ${env:…}} form.
     *
     * <p>Safe to expose precisely because references are only resolved when a request is built, so
     * this endpoint cannot leak a secret even for a source that authenticates successfully.
     */
    @GetMapping(value = "/{name}/definition", produces = MediaType.APPLICATION_JSON_VALUE)
    @Operation(summary = "Show the raw definition, with credential references unresolved")
    public String definition(@PathVariable String name) {
        return parser.toJson(registry.require(name));
    }

    @PostMapping(consumes = MediaType.APPLICATION_JSON_VALUE)
    @Operation(summary = "Register or replace a source (JSON)")
    public ResponseEntity<SourceSummary> registerJson(@RequestBody String body) {
        SourceDefinition def = parser.parseJson(body, "request body");
        return created(def);
    }

    @PostMapping(consumes = {"application/yaml", "application/x-yaml", "text/yaml", "text/plain"})
    @Operation(summary = "Register or replace a source (YAML)")
    public ResponseEntity<SourceSummary> registerYaml(@RequestBody String body) {
        SourceDefinition def = parser.parseYaml(
                new java.io.ByteArrayInputStream(body.getBytes(java.nio.charset.StandardCharsets.UTF_8)),
                "request body");
        return created(def);
    }

    private ResponseEntity<SourceSummary> created(SourceDefinition def) {
        SourceDefinition saved = registry.register(def);
        // A re-registered source may have new credentials; drop any cached token for it.
        authenticators.invalidate(saved.name());
        return ResponseEntity.status(HttpStatus.CREATED).body(summarise(saved));
    }

    @DeleteMapping("/{name}")
    @Operation(summary = "Delete a source definition. Ingested records are kept unless purge=true")
    public ResponseEntity<Map<String, Object>> delete(
            @PathVariable String name,
            @RequestParam(defaultValue = "false") boolean purge) {

        registry.require(name);
        int purged = purge ? records.deleteBySource(name) : 0;
        cursors.reset(name);
        registry.delete(name);
        authenticators.invalidate(name);
        return ResponseEntity.ok(Map.of("deleted", name, "recordsPurged", purged));
    }

    /**
     * Queues a run and returns immediately with its id.
     *
     * <p>202 rather than 200: paginating a live API can take minutes, and holding an HTTP
     * connection open for the duration would make the client's read timeout — not the source's
     * size — decide whether an ingest can succeed.
     */
    @PostMapping("/{name}/ingest")
    @Operation(summary = "Trigger ingestion; returns 202 with a run id to poll")
    public ResponseEntity<TriggerAccepted> ingest(@PathVariable String name) {
        UUID runId = ingestion.trigger(name, Trigger.MANUAL);
        return ResponseEntity.accepted().body(TriggerAccepted.of(runId, name));
    }

    @PostMapping("/ingest")
    @Operation(summary = "Trigger several sources at once; omit 'names' to run every enabled source")
    public ResponseEntity<Map<String, Object>> ingestMany(
            @RequestParam(required = false) List<String> names) {

        List<String> targets = names != null && !names.isEmpty()
                ? names
                : registry.list().stream().filter(SourceDefinition::enabled).map(SourceDefinition::name).toList();

        return ResponseEntity.accepted().body(ingestion.triggerAll(targets, Trigger.MANUAL));
    }

    @GetMapping("/{name}/runs")
    @Operation(summary = "Run history for a source")
    public List<com.intentwise.ingestion.api.dto.Dtos.RunSummary> runsFor(
            @PathVariable String name,
            @RequestParam(defaultValue = "20") int limit) {

        registry.require(name);
        return runs.findRecent(name, null, clamp(limit, 1, 200)).stream()
                .map(com.intentwise.ingestion.api.dto.Dtos.RunSummary::of)
                .toList();
    }

    @GetMapping("/{name}/records")
    @Operation(summary = "Inspect stored records for a source")
    public Page<RecordView> recordsFor(
            @PathVariable String name,
            @RequestParam(defaultValue = "20") int limit,
            @RequestParam(defaultValue = "0") int offset) {

        registry.require(name);
        int safeLimit = clamp(limit, 1, 200);
        List<RecordView> items = records.findBySource(name, safeLimit, Math.max(0, offset)).stream()
                .map(record -> RecordView.of(record, inlinePayload(record.payload())))
                .toList();
        return Page.of(items, safeLimit, Math.max(0, offset));
    }

    @PostMapping("/{name}/cursor/reset")
    @Operation(summary = "Clear the incremental watermark so the next run does a full pull")
    public Map<String, Object> resetCursor(@PathVariable String name) {
        registry.require(name);
        return Map.of("source", name, "cursorCleared", cursors.reset(name));
    }

    /**
     * Parses the stored payload so it appears as a JSON object in the response rather than as an
     * escaped string. Storing raw text and inlining here keeps the database column free of any
     * assumption about payload shape.
     */
    private Object inlinePayload(String payload) {
        try {
            DocumentContext parsed = Json.parse(payload);
            return parsed.json();
        } catch (RuntimeException e) {
            return payload;
        }
    }

    private SourceSummary summarise(SourceDefinition def) {
        IngestionRun lastRun = runs.findRecent(def.name(), null, 1).stream().findFirst().orElse(null);
        return SourceSummary.of(def, lastRun, records.countBySource(def.name()), ingestion.isRunning(def.name()));
    }

    private int clamp(int value, int min, int max) {
        return Math.max(min, Math.min(max, value));
    }
}
