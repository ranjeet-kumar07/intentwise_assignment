package com.intentwise.ingestion.api;

import com.intentwise.ingestion.api.dto.Dtos.RunSummary;
import com.intentwise.ingestion.api.dto.Dtos.ServiceStats;
import com.intentwise.ingestion.config.SourceRegistry;
import com.intentwise.ingestion.engine.IngestionRun.Status;
import com.intentwise.ingestion.engine.IngestionService;
import com.intentwise.ingestion.persistence.IngestionRunRepository;
import com.intentwise.ingestion.persistence.RecordRepository;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** Observe and control ingestion runs. */
@RestController
@RequestMapping("/api/v1")
@Tag(name = "Runs", description = "Observe and control ingestion runs")
public class RunController {

    private final IngestionService ingestion;
    private final IngestionRunRepository runs;
    private final RecordRepository records;
    private final SourceRegistry registry;

    public RunController(IngestionService ingestion,
                         IngestionRunRepository runs,
                         RecordRepository records,
                         SourceRegistry registry) {
        this.ingestion = ingestion;
        this.runs = runs;
        this.records = records;
        this.registry = registry;
    }

    @GetMapping("/runs/{runId}")
    @Operation(summary = "Poll a run. Returns 404 until the run row is committed, then RUNNING then terminal")
    public ResponseEntity<RunSummary> get(@PathVariable UUID runId) {
        return ingestion.findRun(runId)
                .map(run -> ResponseEntity.ok(RunSummary.of(run)))
                .orElseGet(() -> ResponseEntity.notFound().build());
    }

    @GetMapping("/runs")
    @Operation(summary = "Recent runs across all sources, newest first")
    public List<RunSummary> list(
            @RequestParam(required = false) String source,
            @RequestParam(required = false) Status status,
            @RequestParam(defaultValue = "50") int limit) {

        return runs.findRecent(source, status, Math.max(1, Math.min(200, limit))).stream()
                .map(RunSummary::of)
                .toList();
    }

    /**
     * Requests cancellation.
     *
     * <p>Takes effect at the next page boundary rather than mid-request, so this returns "requested"
     * rather than "cancelled" — claiming the latter synchronously would be a lie the caller could
     * act on.
     */
    @PostMapping("/runs/{runId}/cancel")
    @Operation(summary = "Request cancellation of an in-flight run")
    public ResponseEntity<Map<String, Object>> cancel(@PathVariable UUID runId) {
        boolean requested = ingestion.cancel(runId);
        if (!requested) {
            return ResponseEntity.status(409).body(Map.of(
                    "runId", runId,
                    "cancelled", false,
                    "reason", "Run is not in flight on this instance; it may have already finished"));
        }
        return ResponseEntity.ok(Map.of("runId", runId, "cancellationRequested", true));
    }

    @GetMapping("/stats")
    @Operation(summary = "Aggregate view of sources, records and run outcomes")
    public ServiceStats stats() {
        Map<String, Long> bySource = new LinkedHashMap<>();
        registry.list().forEach(def -> bySource.put(def.name(), records.countBySource(def.name())));

        return new ServiceStats(
                bySource.size(),
                records.countAll(),
                runs.countByStatus(Status.SUCCEEDED),
                runs.countByStatus(Status.FAILED),
                runs.countByStatus(Status.PARTIAL),
                runs.countByStatus(Status.RUNNING),
                bySource);
    }
}
