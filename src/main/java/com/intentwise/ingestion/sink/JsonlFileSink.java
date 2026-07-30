package com.intentwise.ingestion.sink;

import com.intentwise.ingestion.extract.ExtractedRecord;
import com.intentwise.ingestion.persistence.WriteResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Writes each run to a newline-delimited JSON file.
 *
 * <p>This exists to prove the {@link Sink} seam with a second implementation whose semantics are
 * genuinely different from the database's — append-only, no natural-key identity, and needing an
 * explicit commit. An S3 sink is the same shape with {@code Files} swapped for a
 * {@code PutObject}/multipart upload, which is the point.
 *
 * <p>Writes go to a {@code .partial} file that is renamed into place only on success. A reader
 * watching the output directory must never see a truncated file from a run that died at page 40,
 * and rename is the closest thing a filesystem offers to the transaction the database sink gets
 * for free. It is the same reason object-store writers stage to a temporary key and copy on
 * completion.
 */
public class JsonlFileSink implements Sink {

    private static final Logger log = LoggerFactory.getLogger(JsonlFileSink.class);

    private final Path directory;
    private final Map<UUID, OpenFile> open = new ConcurrentHashMap<>();

    public JsonlFileSink(Path directory) {
        this.directory = directory;
    }

    @Override
    public String name() {
        return "jsonl";
    }

    @Override
    public void beginRun(String sourceName, UUID runId) {
        try {
            Files.createDirectories(directory);
            Path target = directory.resolve("%s-%s.jsonl".formatted(sourceName, runId));
            Path partial = directory.resolve("%s-%s.jsonl.partial".formatted(sourceName, runId));
            BufferedWriter writer = Files.newBufferedWriter(partial, StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);
            open.put(runId, new OpenFile(writer, partial, target));
        } catch (IOException e) {
            throw new UncheckedIOException("Could not open JSONL output for run " + runId, e);
        }
    }

    @Override
    public WriteResult write(List<ExtractedRecord> batch, UUID runId) {
        OpenFile file = open.get(runId);
        if (file == null) {
            throw new IllegalStateException("write() called for run " + runId + " before beginRun()");
        }
        try {
            for (ExtractedRecord record : batch) {
                // The payload is already compact JSON with no literal newlines (Jackson escapes
                // them), so one record per line holds.
                file.writer.write(record.payload());
                file.writer.newLine();
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed writing to " + file.partial, e);
        }
        // Append-only with no identity: every record is new as far as this sink is concerned.
        return new WriteResult(batch.size(), 0, 0);
    }

    @Override
    public void completeRun(String sourceName, UUID runId) {
        OpenFile file = open.remove(runId);
        if (file == null) {
            return;
        }
        try {
            file.writer.close();
            Files.move(file.partial, file.target, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
            log.info("[{}] wrote {}", sourceName, file.target);
        } catch (IOException e) {
            throw new UncheckedIOException("Could not finalise " + file.target, e);
        }
    }

    @Override
    public void abortRun(String sourceName, UUID runId, Throwable cause) {
        OpenFile file = open.remove(runId);
        if (file == null) {
            return;
        }
        try {
            file.writer.close();
        } catch (IOException e) {
            log.warn("Could not close {} while aborting: {}", file.partial, e.getMessage());
        }
        // Kept, not deleted: the .partial extension already marks it as untrustworthy, and the data
        // it holds is often the fastest way to see what the upstream was returning when the run
        // died. It is never renamed into place, so no reader will mistake it for complete output.
        log.warn("[{}] run {} failed; partial output left at {}", sourceName, runId, file.partial);
    }

    private record OpenFile(BufferedWriter writer, Path partial, Path target) {
    }
}
