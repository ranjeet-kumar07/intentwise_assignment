package com.intentwise.ingestion.persistence;

/**
 * H2 dialect, used by the no-Docker profile.
 *
 * <p>Uses standard SQL {@code MERGE … WHEN MATCHED} rather than H2's shorter legacy
 * {@code MERGE INTO … KEY(…) VALUES} form. The legacy form does a blind replace, which would reset
 * {@code first_seen_at} and {@code revision} on every re-ingest and quietly lose exactly the
 * history the PostgreSQL path is careful to keep — the two backends would then disagree about what
 * a re-run means.
 *
 * <p>Bind parameters inside {@code USING (VALUES …)} are explicitly cast because H2 cannot infer a
 * parameter's type in that position.
 */
public class H2Dialect implements SqlDialect {

    @Override
    public String jsonParameter() {
        return "?";
    }

    @Override
    public String upsertRecordSql() {
        return """
                MERGE INTO ingested_record t
                USING (VALUES (
                    CAST(? AS VARCHAR(64)),
                    CAST(? AS VARCHAR(512)),
                    CAST(? AS CHAR(64)),
                    CAST(? AS CLOB),
                    CAST(? AS TIMESTAMP WITH TIME ZONE),
                    CAST(? AS TIMESTAMP WITH TIME ZONE),
                    CAST(? AS TIMESTAMP WITH TIME ZONE),
                    CAST(? AS UUID)
                )) s (source_name, natural_key, content_hash, payload, event_time,
                      first_seen_at, last_seen_at, last_run_id)
                ON t.source_name = s.source_name AND t.natural_key = s.natural_key
                WHEN MATCHED THEN UPDATE SET
                    content_hash = s.content_hash,
                    payload      = s.payload,
                    event_time   = s.event_time,
                    last_seen_at = s.last_seen_at,
                    last_run_id  = s.last_run_id,
                    revision     = t.revision
                                   + CASE WHEN t.content_hash <> s.content_hash THEN 1 ELSE 0 END
                WHEN NOT MATCHED THEN INSERT
                    (source_name, natural_key, content_hash, payload, event_time,
                     first_seen_at, last_seen_at, last_run_id, revision)
                    VALUES (s.source_name, s.natural_key, s.content_hash, s.payload, s.event_time,
                            s.first_seen_at, s.last_seen_at, s.last_run_id, 1)
                """;
    }

    @Override
    public String upsertCursorSql() {
        return """
                MERGE INTO source_cursor t
                USING (VALUES (
                    CAST(? AS VARCHAR(64)),
                    CAST(? AS VARCHAR(255)),
                    CAST(? AS TIMESTAMP WITH TIME ZONE),
                    CAST(? AS UUID)
                )) s (source_name, cursor_value, updated_at, last_run_id)
                ON t.source_name = s.source_name
                WHEN MATCHED THEN UPDATE SET
                    cursor_value = s.cursor_value,
                    updated_at   = s.updated_at,
                    last_run_id  = s.last_run_id
                WHEN NOT MATCHED THEN INSERT (source_name, cursor_value, updated_at, last_run_id)
                    VALUES (s.source_name, s.cursor_value, s.updated_at, s.last_run_id)
                """;
    }

    @Override
    public String upsertSourceDefinitionSql() {
        return """
                MERGE INTO source_definition t
                USING (VALUES (
                    CAST(? AS VARCHAR(64)),
                    CAST(? AS VARCHAR(255)),
                    CAST(? AS VARCHAR(16)),
                    CAST(? AS CLOB),
                    CAST(? AS TIMESTAMP WITH TIME ZONE),
                    CAST(? AS TIMESTAMP WITH TIME ZONE)
                )) s (name, display_name, origin, definition, created_at, updated_at)
                ON t.name = s.name
                WHEN MATCHED THEN UPDATE SET
                    display_name = s.display_name,
                    origin       = s.origin,
                    definition   = s.definition,
                    updated_at   = s.updated_at
                WHEN NOT MATCHED THEN INSERT (name, display_name, origin, definition, created_at, updated_at)
                    VALUES (s.name, s.display_name, s.origin, s.definition, s.created_at, s.updated_at)
                """;
    }

    @Override
    public boolean supportsJsonContainment() {
        return false;
    }
}
