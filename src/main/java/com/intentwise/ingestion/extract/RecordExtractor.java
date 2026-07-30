package com.intentwise.ingestion.extract;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.intentwise.ingestion.config.model.ExtractionSpec;
import com.intentwise.ingestion.config.model.SourceDefinition;
import com.intentwise.ingestion.util.Json;
import com.jayway.jsonpath.DocumentContext;
import com.jayway.jsonpath.PathNotFoundException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * Pulls records out of a response body and gives each one an identity.
 *
 * <p><b>Schema-on-read.</b> Records are stored as JSON exactly as the upstream sent them, with no
 * per-source table and no mapping layer. That is what lets a new source be onboarded with config
 * alone, and it is also the right call for ingestion specifically: an upstream that adds a field
 * mid-run must not break the pipeline, and reshaping data before it has landed means an upstream
 * schema change can destroy data you never got the chance to keep. Interpretation is deferred to
 * whoever queries the table.
 *
 * <p><b>Identity.</b> With a configured id path, the natural key is that value and the content hash
 * detects updates, so re-running is a no-op for unchanged records and an update for changed ones.
 * Without one, the natural key falls back to the content hash: byte-identical records still
 * de-duplicate, but an <em>update</em> to a record becomes indistinguishable from a new record and
 * lands as a second row. That degradation is deliberate and surfaced as a warning rather than an
 * error — plenty of useful endpoints have no stable id, and refusing to ingest them would be worse.
 */
@Component
public class RecordExtractor {

    private static final Logger log = LoggerFactory.getLogger(RecordExtractor.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** Unit Separator: cannot appear unescaped inside a JSON string, so it is safe as a key delimiter. */
    private static final char COMPOSITE_KEY_SEPARATOR = '\u001F';

    /**
     * @param pageIndex   which page these records came from
     * @param strictPaths whether a missing {@code recordsPath} is an error. True on the first page,
     *                    where it means the config is wrong; false afterwards, where a shape change
     *                    mid-run is better handled as an empty page than as a lost run.
     */
    public List<ExtractedRecord> extract(SourceDefinition def,
                                         DocumentContext body,
                                         int pageIndex,
                                         boolean strictPaths) {
        ExtractionSpec spec = def.extraction();
        Object raw;
        try {
            raw = body.read(spec.recordsPath());
        } catch (PathNotFoundException e) {
            return absent(def, spec, pageIndex, strictPaths, e);
        }
        // Checked explicitly as well as via the exception: some JSONPath configurations resolve a
        // missing leaf to null instead of throwing, and a misspelled recordsPath must not be able
        // to slip through as "zero records" under either behaviour.
        if (raw == null) {
            return absent(def, spec, pageIndex, strictPaths, null);
        }

        JsonNode node = MAPPER.valueToTree(raw);
        List<JsonNode> records = new ArrayList<>();
        if (node.isArray()) {
            node.forEach(records::add);
        } else if (!node.isNull() && !node.isMissingNode()) {
            // A path that resolves to a single object is a legitimate single-record response.
            records.add(node);
        }

        if (!spec.hasNaturalKey() && pageIndex == 0 && !records.isEmpty()) {
            log.warn("[{}] no extraction.idPath configured — de-duplicating on content hash, so "
                    + "updates to existing records will land as new rows", def.name());
        }

        List<ExtractedRecord> extracted = new ArrayList<>(records.size());
        for (JsonNode record : records) {
            extracted.add(toRecord(def, spec, normalise(record), pageIndex));
        }
        return extracted;
    }

    /**
     * Handles a {@code recordsPath} that matched nothing.
     *
     * <p>Strict on the first page, where it means the configuration is wrong and a run reporting
     * success having stored nothing would be worse than a clear failure. Lenient afterwards, where
     * a mid-run shape change is better absorbed as an empty page than as a lost run.
     */
    private List<ExtractedRecord> absent(SourceDefinition def,
                                         ExtractionSpec spec,
                                         int pageIndex,
                                         boolean strictPaths,
                                         Throwable cause) {
        if (strictPaths) {
            throw new ExtractionException(
                    ("extraction.recordsPath '%s' matched nothing in the response from '%s'. "
                            + "Check the path against the actual payload shape.")
                            .formatted(spec.recordsPath(), def.name()), cause);
        }
        log.warn("[{}] page {} has no '{}'; treating as empty", def.name(), pageIndex, spec.recordsPath());
        return List.of();
    }

    /**
     * Wraps a scalar record in an object.
     *
     * <p>Some endpoints return arrays of bare strings or numbers. Storing those as-is would make the
     * payload column inconsistently typed, so a scalar becomes {@code {"value": …}} and stays
     * queryable alongside everything else.
     */
    private JsonNode normalise(JsonNode record) {
        if (record.isObject() || record.isArray()) {
            return record;
        }
        ObjectNode wrapper = MAPPER.createObjectNode();
        wrapper.set("value", record);
        return wrapper;
    }

    private ExtractedRecord toRecord(SourceDefinition def, ExtractionSpec spec, JsonNode record, int pageIndex) {
        String payload = record.toString();
        String contentHash = JsonCanonicalizer.hash(record);

        // Parsed once per record and reused. Id and timestamp are two separate path reads, and
        // re-parsing the record for each would double the extraction cost of every run.
        DocumentContext parsed = needsPathReads(spec) ? Json.parse(payload) : null;

        String naturalKey = naturalKey(spec, parsed, contentHash);
        Instant eventTime = EventTimes.parse(readPath(parsed, spec.timestampPath())).orElse(null);
        return new ExtractedRecord(def.name(), naturalKey, contentHash, payload, eventTime, pageIndex);
    }

    private boolean needsPathReads(ExtractionSpec spec) {
        return spec.hasNaturalKey() || (spec.timestampPath() != null && !spec.timestampPath().isBlank());
    }

    private String naturalKey(ExtractionSpec spec, DocumentContext record, String contentHash) {
        if (spec.idPath() != null && !spec.idPath().isBlank()) {
            String id = readPath(record, spec.idPath());
            if (id != null && !id.isBlank()) {
                return id;
            }
            // Configured but absent on this record: fall back rather than drop the record, and let
            // the content hash keep it de-duplicated.
            return contentHash;
        }
        if (!spec.idFields().isEmpty()) {
            StringBuilder composite = new StringBuilder();
            for (String field : spec.idFields()) {
                String value = readPath(record, field.startsWith("$") ? field : "$." + field);
                composite.append(value == null ? "" : value).append(COMPOSITE_KEY_SEPARATOR);
            }
            return JsonCanonicalizer.hashText(composite.toString());
        }
        return contentHash;
    }

    private String readPath(DocumentContext record, String path) {
        if (record == null || path == null || path.isBlank()) {
            return null;
        }
        try {
            Object value = record.read(path);
            return value == null ? null : String.valueOf(value);
        } catch (PathNotFoundException e) {
            return null;
        } catch (RuntimeException e) {
            log.debug("Could not read '{}' from record: {}", path, e.getMessage());
            return null;
        }
    }

    /** Thrown when a response does not match the configured extraction shape. */
    public static class ExtractionException extends RuntimeException {
        public ExtractionException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
