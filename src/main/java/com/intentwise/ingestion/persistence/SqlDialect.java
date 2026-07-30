package com.intentwise.ingestion.persistence;

/**
 * The handful of places where PostgreSQL and H2 genuinely differ.
 *
 * <p>Kept to a deliberately tiny surface. Everything else in the persistence layer is plain SQL
 * that both accept, so this is two short strings rather than a dialect framework — and if a third
 * database is ever needed, the cost of adding it is visible here in full.
 */
public interface SqlDialect {

    /**
     * The placeholder used when binding a JSON payload.
     *
     * <p>PostgreSQL will not implicitly coerce a JDBC string into {@code jsonb}, so the cast has to
     * be in the SQL. The alternative — {@code stringtype=unspecified} on the connection URL — turns
     * the coercion on globally and would happily accept a mistyped bind anywhere else in the app.
     */
    String jsonParameter();

    /** Upsert into {@code ingested_record}, keyed on {@code (source_name, natural_key)}. */
    String upsertRecordSql();

    /** Upsert into {@code source_cursor}, keyed on {@code source_name}. */
    String upsertCursorSql();

    /** Upsert into {@code source_definition}, keyed on {@code name}. */
    String upsertSourceDefinitionSql();

    /** Whether payload containment queries ({@code @>}) are available. */
    boolean supportsJsonContainment();
}
