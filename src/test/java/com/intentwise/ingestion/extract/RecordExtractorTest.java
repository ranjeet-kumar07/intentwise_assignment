package com.intentwise.ingestion.extract;

import com.intentwise.ingestion.config.model.ExtractionSpec;
import com.intentwise.ingestion.config.model.SourceDefinition;
import com.intentwise.ingestion.util.Json;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RecordExtractorTest {

    private final RecordExtractor extractor = new RecordExtractor();

    private SourceDefinition sourceWith(ExtractionSpec extraction) {
        return new SourceDefinition("test-source", null, null, true,
                new com.intentwise.ingestion.config.model.RequestSpec("https://a.com", "/x", "GET", null, null),
                null, null, extraction, null, null, null, null);
    }

    private List<ExtractedRecord> extract(String body, ExtractionSpec spec) {
        return extractor.extract(sourceWith(spec), Json.parse(body), 0, true);
    }

    @Test
    @DisplayName("pulls records from a nested array")
    void nestedArray() {
        List<ExtractedRecord> records = extract(
                "{\"results\":[{\"id\":1,\"n\":\"a\"},{\"id\":2,\"n\":\"b\"}]}",
                new ExtractionSpec("$.results", "$.id", null, null));

        assertThat(records).hasSize(2);
        assertThat(records).extracting(ExtractedRecord::naturalKey).containsExactly("1", "2");
    }

    @Test
    @DisplayName("handles a root-array body")
    void rootArray() {
        List<ExtractedRecord> records = extract(
                "[{\"date\":\"2024-03-01\"},{\"date\":\"2024-03-02\"}]",
                new ExtractionSpec("$", "$.date", null, null));

        assertThat(records).extracting(ExtractedRecord::naturalKey)
                .containsExactly("2024-03-01", "2024-03-02");
    }

    @Test
    @DisplayName("a single object at the path is one record, not an error")
    void singleObject() {
        List<ExtractedRecord> records = extract(
                "{\"data\":{\"id\":7}}", new ExtractionSpec("$.data", "$.id", null, null));

        assertThat(records).hasSize(1);
        assertThat(records.getFirst().naturalKey()).isEqualTo("7");
    }

    @Test
    @DisplayName("an empty array yields no records and no error")
    void emptyArray() {
        assertThat(extract("{\"results\":[]}", new ExtractionSpec("$.results", "$.id", null, null)))
                .isEmpty();
    }

    @Test
    @DisplayName("a recordsPath that matches nothing fails loudly on the first page")
    void missingPathIsStrictOnFirstPage() {
        // Silently returning zero records here would let a typo produce a run that reports success
        // having ingested nothing.
        assertThatThrownBy(() -> extract("{\"items\":[]}", new ExtractionSpec("$.results", null, null, null)))
                .isInstanceOf(RecordExtractor.ExtractionException.class)
                .hasMessageContaining("recordsPath");
    }

    @Test
    @DisplayName("a missing recordsPath on a later page is tolerated as an empty page")
    void missingPathIsLenientLater() {
        List<ExtractedRecord> records = extractor.extract(
                sourceWith(new ExtractionSpec("$.results", null, null, null)),
                Json.parse("{\"items\":[]}"), 3, false);

        assertThat(records).isEmpty();
    }

    @Test
    @DisplayName("without an id path, identical records share a key and de-duplicate")
    void contentHashAsFallbackKey() {
        List<ExtractedRecord> records = extract(
                "[{\"a\":1},{\"a\":1},{\"a\":2}]", new ExtractionSpec("$", null, null, null));

        assertThat(records.get(0).naturalKey()).isEqualTo(records.get(1).naturalKey());
        assertThat(records.get(0).naturalKey()).isNotEqualTo(records.get(2).naturalKey());
    }

    @Test
    @DisplayName("a composite key is built from several fields")
    void compositeKey() {
        List<ExtractedRecord> records = extract(
                "[{\"name\":\"bulbasaur\",\"url\":\"https://p/1/\"},{\"name\":\"ivysaur\",\"url\":\"https://p/2/\"}]",
                new ExtractionSpec("$", null, List.of("url"), null));

        assertThat(records).hasSize(2);
        assertThat(records.get(0).naturalKey()).isNotEqualTo(records.get(1).naturalKey());
    }

    @Test
    @DisplayName("composite keys cannot collide by field-boundary ambiguity")
    void compositeKeyNoAmbiguity() {
        // ("a", "bc") and ("ab", "c") must not produce the same key.
        List<ExtractedRecord> first = extract(
                "[{\"x\":\"a\",\"y\":\"bc\"}]", new ExtractionSpec("$", null, List.of("x", "y"), null));
        List<ExtractedRecord> second = extract(
                "[{\"x\":\"ab\",\"y\":\"c\"}]", new ExtractionSpec("$", null, List.of("x", "y"), null));

        assertThat(first.getFirst().naturalKey()).isNotEqualTo(second.getFirst().naturalKey());
    }

    @Test
    @DisplayName("an id path that is absent on a record falls back to the content hash")
    void missingIdFallsBack() {
        List<ExtractedRecord> records = extract(
                "[{\"id\":1},{\"noId\":true}]", new ExtractionSpec("$", "$.id", null, null));

        assertThat(records).hasSize(2);
        assertThat(records.get(0).naturalKey()).isEqualTo("1");
        assertThat(records.get(1).naturalKey()).hasSize(64);
    }

    @Test
    @DisplayName("scalar records are wrapped so the payload column stays consistently typed")
    void wrapsScalars() {
        List<ExtractedRecord> records = extract("[\"alpha\",\"beta\"]", new ExtractionSpec("$", null, null, null));

        assertThat(records).hasSize(2);
        assertThat(records.getFirst().payload()).isEqualTo("{\"value\":\"alpha\"}");
    }

    @Test
    @DisplayName("event times are parsed from the configured path")
    void parsesEventTime() {
        List<ExtractedRecord> records = extract(
                "[{\"id\":1,\"created\":\"2017-11-04T18:48:46.250Z\"}]",
                new ExtractionSpec("$", "$.id", null, "$.created"));

        assertThat(records.getFirst().eventTime()).isEqualTo(Instant.parse("2017-11-04T18:48:46.250Z"));
    }

    @Test
    @DisplayName("an unparseable timestamp leaves the event time null rather than failing the run")
    void unparseableTimestamp() {
        List<ExtractedRecord> records = extract(
                "[{\"id\":1,\"created\":\"sometime last tuesday\"}]",
                new ExtractionSpec("$", "$.id", null, "$.created"));

        assertThat(records.getFirst().eventTime()).isNull();
        assertThat(records.getFirst().naturalKey()).isEqualTo("1");
    }

    @Test
    @DisplayName("identical records produce identical content hashes across extractions")
    void stableHashing() {
        String key1 = extract("[{\"a\":1,\"b\":2}]", new ExtractionSpec("$", null, null, null))
                .getFirst().contentHash();
        String key2 = extract("[{\"b\":2,\"a\":1}]", new ExtractionSpec("$", null, null, null))
                .getFirst().contentHash();

        assertThat(key1).isEqualTo(key2);
    }
}
