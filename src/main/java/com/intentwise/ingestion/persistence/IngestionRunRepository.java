package com.intentwise.ingestion.persistence;

import com.intentwise.ingestion.engine.IngestionRun;
import com.intentwise.ingestion.engine.IngestionRun.Status;
import com.intentwise.ingestion.engine.IngestionRun.Trigger;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Reads and writes {@link IngestionRun} audit rows. */
@Repository
public class IngestionRunRepository {

    private final JdbcTemplate jdbc;

    public IngestionRunRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /** Records a run as started. Committed immediately so the run is observable while in flight. */
    public void insertStarted(IngestionRun run) {
        jdbc.update("""
                        INSERT INTO ingestion_run
                            (id, source_name, status, trigger_type, started_at, cursor_before)
                        VALUES (?, ?, ?, ?, ?, ?)
                        """,
                run.id(), run.sourceName(), run.status().name(), run.trigger().name(),
                Timestamp.from(run.startedAt()), run.cursorBefore());
    }

    /** Records the outcome. Called exactly once per run, from a finally block. */
    public void update(IngestionRun run) {
        jdbc.update("""
                        UPDATE ingestion_run SET
                            status = ?, finished_at = ?, duration_ms = ?,
                            pages_fetched = ?, http_requests = ?, bytes_downloaded = ?,
                            records_extracted = ?, records_new = ?, records_updated = ?,
                            records_unchanged = ?, records_failed = ?,
                            cursor_after = ?, stop_reason = ?, error_type = ?, error_message = ?
                        WHERE id = ?
                        """,
                run.status().name(),
                run.finishedAt() == null ? null : Timestamp.from(run.finishedAt()),
                run.durationMs(),
                run.pagesFetched(), run.httpRequests(), run.bytesDownloaded(),
                run.recordsExtracted(), run.recordsNew(), run.recordsUpdated(),
                run.recordsUnchanged(), run.recordsFailed(),
                run.cursorAfter(), run.stopReason(), run.errorType(), truncate(run.errorMessage()),
                run.id());
    }

    public Optional<IngestionRun> findById(UUID id) {
        return jdbc.query("SELECT * FROM ingestion_run WHERE id = ?", MAPPER, id).stream().findFirst();
    }

    public List<IngestionRun> findRecent(String sourceName, Status status, int limit) {
        StringBuilder sql = new StringBuilder("SELECT * FROM ingestion_run WHERE 1 = 1");
        List<Object> args = new java.util.ArrayList<>();
        if (sourceName != null && !sourceName.isBlank()) {
            sql.append(" AND source_name = ?");
            args.add(sourceName);
        }
        if (status != null) {
            sql.append(" AND status = ?");
            args.add(status.name());
        }
        sql.append(" ORDER BY started_at DESC LIMIT ?");
        args.add(limit);
        return jdbc.query(sql.toString(), MAPPER, args.toArray());
    }

    /** The most recent successful or partial run, used to decide whether a source is healthy. */
    public Optional<IngestionRun> findLastCompleted(String sourceName) {
        return jdbc.query("""
                        SELECT * FROM ingestion_run
                        WHERE source_name = ? AND status IN ('SUCCEEDED', 'PARTIAL')
                        ORDER BY started_at DESC LIMIT 1
                        """, MAPPER, sourceName).stream().findFirst();
    }

    /**
     * Marks runs left {@code RUNNING} by a crash as {@code FAILED}.
     *
     * <p>Called at startup. Without it, a process killed mid-run leaves a row that claims to be in
     * flight forever, which blocks the engine's "one run per source" guard and makes every
     * subsequent trigger fail for a reason nobody can see.
     */
    public int failOrphanedRuns() {
        return jdbc.update("""
                UPDATE ingestion_run
                SET status = 'FAILED',
                    finished_at = CURRENT_TIMESTAMP,
                    error_type = 'ProcessTerminated',
                    error_message = 'Run was still marked RUNNING at startup; the process that owned it did not finish'
                WHERE status = 'RUNNING'
                """);
    }

    public long countByStatus(Status status) {
        Long count = jdbc.queryForObject(
                "SELECT COUNT(*) FROM ingestion_run WHERE status = ?", Long.class, status.name());
        return count == null ? 0 : count;
    }

    /** Error messages can be arbitrarily long upstream HTML; keep the column sane. */
    private String truncate(String message) {
        if (message == null) {
            return null;
        }
        return message.length() <= 4000 ? message : message.substring(0, 4000) + "… [truncated]";
    }

    private static final RowMapper<IngestionRun> MAPPER = (ResultSet rs, int rowNum) -> new IngestionRun(
            rs.getObject("id", UUID.class),
            rs.getString("source_name"),
            Status.valueOf(rs.getString("status")),
            Trigger.valueOf(rs.getString("trigger_type")),
            instant(rs, "started_at"),
            instant(rs, "finished_at"),
            (Long) rs.getObject("duration_ms"),
            rs.getInt("pages_fetched"),
            rs.getInt("http_requests"),
            rs.getLong("bytes_downloaded"),
            rs.getLong("records_extracted"),
            rs.getLong("records_new"),
            rs.getLong("records_updated"),
            rs.getLong("records_unchanged"),
            rs.getLong("records_failed"),
            rs.getString("cursor_before"),
            rs.getString("cursor_after"),
            rs.getString("stop_reason"),
            rs.getString("error_type"),
            rs.getString("error_message"));

    private static Instant instant(ResultSet rs, String column) throws SQLException {
        Timestamp ts = rs.getTimestamp(column);
        return ts == null ? null : ts.toInstant();
    }
}
