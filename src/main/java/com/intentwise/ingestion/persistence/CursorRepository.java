package com.intentwise.ingestion.persistence;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

/**
 * Stores the incremental watermark for each source.
 *
 * <p>The cursor is advanced only after a run finishes cleanly. Advancing it as pages arrive would
 * be faster to recover from, but a run that fails at page 40 of 50 would then have moved the
 * watermark past data it never wrote — and the next run would skip it permanently. Re-reading
 * pages after a failure is cheap; silently losing records is not.
 */
@Repository
public class CursorRepository {

    private final JdbcTemplate jdbc;
    private final SqlDialect dialect;

    public CursorRepository(JdbcTemplate jdbc, SqlDialect dialect) {
        this.jdbc = jdbc;
        this.dialect = dialect;
    }

    public Optional<String> find(String sourceName) {
        return jdbc.query("SELECT cursor_value FROM source_cursor WHERE source_name = ?",
                        (rs, n) -> rs.getString("cursor_value"), sourceName)
                .stream().findFirst();
    }

    public void save(String sourceName, String cursorValue, UUID runId) {
        jdbc.update(dialect.upsertCursorSql(),
                sourceName, cursorValue, Timestamp.from(Instant.now()), runId);
    }

    /** Clears a source's watermark, forcing the next run to do a full pull. */
    public boolean reset(String sourceName) {
        return jdbc.update("DELETE FROM source_cursor WHERE source_name = ?", sourceName) > 0;
    }
}
