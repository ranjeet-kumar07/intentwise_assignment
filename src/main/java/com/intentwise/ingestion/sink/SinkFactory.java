package com.intentwise.ingestion.sink;

import com.intentwise.ingestion.config.model.SinkSpec;
import com.intentwise.ingestion.config.model.SourceDefinition;
import com.intentwise.ingestion.persistence.RecordRepository;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.nio.file.Path;
import java.util.List;

/**
 * Builds the sinks a source's config asks for.
 *
 * <p>Adding a destination means writing one {@link Sink}, adding a constant to
 * {@code Enums.SinkType}, and adding a case here — three small edits in one place, with no change
 * to the engine, the extractor or any existing source definition.
 */
@Component
public class SinkFactory {

    private final RecordRepository records;
    private final Path defaultJsonlDirectory;

    public SinkFactory(RecordRepository records,
                       @Value("${ingestion.sinks.jsonl.directory:./data/jsonl}") String defaultJsonlDirectory) {
        this.records = records;
        this.defaultJsonlDirectory = Path.of(defaultJsonlDirectory);
    }

    public List<Sink> create(SourceDefinition def) {
        return def.sinks().stream().map(this::create).toList();
    }

    private Sink create(SinkSpec spec) {
        return switch (spec.type()) {
            case JDBC -> new JdbcSink(records);
            case JSONL -> new JsonlFileSink(
                    Path.of(spec.option("directory", defaultJsonlDirectory.toString())));
        };
    }
}
