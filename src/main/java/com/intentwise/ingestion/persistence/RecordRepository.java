package com.intentwise.ingestion.persistence;

import com.intentwise.ingestion.extract.ExtractedRecord;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** Batch reads and writes for ingested records. */
@Repository
public class RecordRepository {

    /** Bind-parameter ceiling per lookup; well under the 65,535 a PostgreSQL statement allows. */
    private static final int LOOKUP_CHUNK = 500;

    private final JdbcTemplate jdbc;
    private final SqlDialect dialect;

    public RecordRepository(JdbcTemplate jdbc, SqlDialect dialect) {
        this.jdbc = jdbc;
        this.dialect = dialect;
    }

    /**
     * Upserts a batch and reports what changed.
     *
     * <p>Runs as one transaction: a page is written completely or not at all, so a failure
     * mid-batch cannot leave half a page behind and make the run's counts a lie.
     *
     * <p>Classification comes from reading the existing content hashes first, then upserting.
     * The alternative — {@code RETURNING (xmax = 0)} — is one round trip fewer but is PostgreSQL
     * only and does not batch cleanly through {@code JdbcTemplate}. The read-then-write pair is
     * exact here because the engine holds a per-source lock, so no concurrent run of the same
     * source can change these rows in between; the upsert (rather than a plain insert) still makes
     * the write itself safe if that assumption is ever violated.
     */
    @Transactional
    public WriteResult upsertBatch(List<ExtractedRecord> records, UUID runId) {
        if (records.isEmpty()) {
            return WriteResult.EMPTY;
        }
        // Later duplicates within one batch win, matching what the upsert would do row by row.
        Map<String, ExtractedRecord> deduped = new LinkedHashMap<>();
        for (ExtractedRecord record : records) {
            deduped.put(record.naturalKey(), record);
        }
        List<ExtractedRecord> batch = new ArrayList<>(deduped.values());
        String sourceName = batch.getFirst().sourceName();

        Map<String, String> existing = existingHashes(sourceName, deduped.keySet());

        long inserted = 0;
        long updated = 0;
        long unchanged = 0;
        for (ExtractedRecord record : batch) {
            String previous = existing.get(record.naturalKey());
            if (previous == null) {
                inserted++;
            } else if (previous.equals(record.contentHash())) {
                unchanged++;
            } else {
                updated++;
            }
        }

        Instant now = Instant.now();
        jdbc.batchUpdate(dialect.upsertRecordSql(), new org.springframework.jdbc.core.BatchPreparedStatementSetter() {
            @Override
            public void setValues(PreparedStatement ps, int i) throws SQLException {
                ExtractedRecord record = batch.get(i);
                ps.setString(1, record.sourceName());
                ps.setString(2, truncateKey(record.naturalKey()));
                ps.setString(3, record.contentHash());
                ps.setString(4, record.payload());
                if (record.eventTime() == null) {
                    ps.setNull(5, Types.TIMESTAMP);
                } else {
                    ps.setTimestamp(5, Timestamp.from(record.eventTime()));
                }
                ps.setTimestamp(6, Timestamp.from(now));
                ps.setTimestamp(7, Timestamp.from(now));
                ps.setObject(8, runId);
            }

            @Override
            public int getBatchSize() {
                return batch.size();
            }
        });

        return new WriteResult(inserted, updated, unchanged);
    }

    private Map<String, String> existingHashes(String sourceName, Collection<String> keys) {
        Map<String, String> hashes = new HashMap<>();
        List<String> all = new ArrayList<>(keys);
        for (int start = 0; start < all.size(); start += LOOKUP_CHUNK) {
            List<String> chunk = all.subList(start, Math.min(start + LOOKUP_CHUNK, all.size()));
            String placeholders = String.join(",", java.util.Collections.nCopies(chunk.size(), "?"));
            List<Object> args = new ArrayList<>();
            args.add(sourceName);
            args.addAll(chunk);
            jdbc.query("SELECT natural_key, content_hash FROM ingested_record "
                            + "WHERE source_name = ? AND natural_key IN (" + placeholders + ")",
                    rs -> {
                        hashes.put(rs.getString("natural_key"), rs.getString("content_hash"));
                    },
                    args.toArray());
        }
        return hashes;
    }

    /**
     * Natural keys come from upstream data and are occasionally enormous (a full URL, a long
     * composite). Truncating keeps the unique index usable; the low collision risk this introduces
     * is preferable to failing the run on an oversized key.
     */
    private String truncateKey(String key) {
        return key.length() <= 512 ? key : key.substring(0, 448) + "#"
                + com.intentwise.ingestion.extract.JsonCanonicalizer.hashText(key);
    }

    public long countBySource(String sourceName) {
        Long count = jdbc.queryForObject(
                "SELECT COUNT(*) FROM ingested_record WHERE source_name = ?", Long.class, sourceName);
        return count == null ? 0 : count;
    }

    public long countAll() {
        Long count = jdbc.queryForObject("SELECT COUNT(*) FROM ingested_record", Long.class);
        return count == null ? 0 : count;
    }

    /** Page through stored records, newest first, for inspecting what a run produced. */
    public List<StoredRecord> findBySource(String sourceName, int limit, int offset) {
        return jdbc.query("""
                        SELECT source_name, natural_key, content_hash, payload, event_time,
                               first_seen_at, last_seen_at, last_run_id, revision
                        FROM ingested_record
                        WHERE source_name = ?
                        ORDER BY last_seen_at DESC, natural_key ASC
                        LIMIT ? OFFSET ?
                        """,
                (rs, n) -> new StoredRecord(
                        rs.getString("source_name"),
                        rs.getString("natural_key"),
                        rs.getString("content_hash"),
                        rs.getString("payload"),
                        rs.getTimestamp("event_time") == null ? null : rs.getTimestamp("event_time").toInstant(),
                        rs.getTimestamp("first_seen_at").toInstant(),
                        rs.getTimestamp("last_seen_at").toInstant(),
                        rs.getObject("last_run_id", UUID.class),
                        rs.getInt("revision")),
                sourceName, limit, offset);
    }

    public int deleteBySource(String sourceName) {
        return jdbc.update("DELETE FROM ingested_record WHERE source_name = ?", sourceName);
    }

    /** A stored record as returned to API callers. */
    public record StoredRecord(
            String sourceName,
            String naturalKey,
            String contentHash,
            String payload,
            Instant eventTime,
            Instant firstSeenAt,
            Instant lastSeenAt,
            UUID lastRunId,
            int revision) {
    }
}
