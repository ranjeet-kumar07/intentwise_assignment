package com.intentwise.ingestion.persistence;

/** PostgreSQL dialect: {@code jsonb} casts and {@code ON CONFLICT} upserts. */
public class PostgresDialect implements SqlDialect {

    @Override
    public String jsonParameter() {
        return "CAST(? AS jsonb)";
    }

    /**
     * {@code revision} advances only when the content actually changed, so re-ingesting an
     * unchanged feed leaves the version history alone while still refreshing {@code last_seen_at}.
     * That distinction is what makes "this record is still present upstream" and "this record was
     * modified" two separately answerable questions.
     */
    @Override
    public String upsertRecordSql() {
        return """
                INSERT INTO ingested_record
                    (source_name, natural_key, content_hash, payload, event_time,
                     first_seen_at, last_seen_at, last_run_id, revision)
                VALUES (?, ?, ?, CAST(? AS jsonb), ?, ?, ?, ?, 1)
                ON CONFLICT (source_name, natural_key) DO UPDATE SET
                    content_hash = EXCLUDED.content_hash,
                    payload      = EXCLUDED.payload,
                    event_time   = EXCLUDED.event_time,
                    last_seen_at = EXCLUDED.last_seen_at,
                    last_run_id  = EXCLUDED.last_run_id,
                    revision     = ingested_record.revision
                                   + CASE WHEN ingested_record.content_hash <> EXCLUDED.content_hash
                                          THEN 1 ELSE 0 END
                """;
    }

    @Override
    public String upsertCursorSql() {
        return """
                INSERT INTO source_cursor (source_name, cursor_value, updated_at, last_run_id)
                VALUES (?, ?, ?, ?)
                ON CONFLICT (source_name) DO UPDATE SET
                    cursor_value = EXCLUDED.cursor_value,
                    updated_at   = EXCLUDED.updated_at,
                    last_run_id  = EXCLUDED.last_run_id
                """;
    }

    @Override
    public String upsertSourceDefinitionSql() {
        return """
                INSERT INTO source_definition (name, display_name, origin, definition, created_at, updated_at)
                VALUES (?, ?, ?, CAST(? AS jsonb), ?, ?)
                ON CONFLICT (name) DO UPDATE SET
                    display_name = EXCLUDED.display_name,
                    origin       = EXCLUDED.origin,
                    definition   = EXCLUDED.definition,
                    updated_at   = EXCLUDED.updated_at
                """;
    }

    @Override
    public boolean supportsJsonContainment() {
        return true;
    }
}
