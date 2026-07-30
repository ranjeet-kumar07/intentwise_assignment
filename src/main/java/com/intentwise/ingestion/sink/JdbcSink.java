package com.intentwise.ingestion.sink;

import com.intentwise.ingestion.extract.ExtractedRecord;
import com.intentwise.ingestion.persistence.RecordRepository;
import com.intentwise.ingestion.persistence.WriteResult;

import java.util.List;
import java.util.UUID;

/**
 * The default destination: upsert into {@code ingested_record}.
 *
 * <p>Partial output is kept on failure. A run that fetched 40 of 50 pages really did retrieve those
 * 40 pages' worth of data, and discarding it would mean paying the upstream's rate limit twice for
 * the same rows. The upsert makes the re-run idempotent, so keeping partial progress costs nothing
 * in correctness, and the run's {@code PARTIAL} status is what tells you not to trust it as
 * complete.
 */
public class JdbcSink implements Sink {

    private final RecordRepository records;

    public JdbcSink(RecordRepository records) {
        this.records = records;
    }

    @Override
    public String name() {
        return "jdbc";
    }

    @Override
    public WriteResult write(List<ExtractedRecord> batch, UUID runId) {
        return records.upsertBatch(batch, runId);
    }
}
