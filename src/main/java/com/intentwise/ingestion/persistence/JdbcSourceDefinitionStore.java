package com.intentwise.ingestion.persistence;

import com.intentwise.ingestion.config.SourceDefinitionParser;
import com.intentwise.ingestion.config.SourceDefinitionStore;
import com.intentwise.ingestion.config.model.SourceDefinition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * Persists source definitions as JSON documents.
 *
 * <p>Stored as a document rather than shredded across typed columns. Definitions are read whole and
 * written whole, they are the input to a config parser that already validates them, and normalising
 * them would mean a schema migration every time a new pagination or auth strategy is added — which
 * would defeat the point of making sources data in the first place.
 */
@Repository
public class JdbcSourceDefinitionStore implements SourceDefinitionStore {

    private static final Logger log = LoggerFactory.getLogger(JdbcSourceDefinitionStore.class);

    private final JdbcTemplate jdbc;
    private final SqlDialect dialect;
    private final SourceDefinitionParser parser;

    public JdbcSourceDefinitionStore(JdbcTemplate jdbc, SqlDialect dialect, SourceDefinitionParser parser) {
        this.jdbc = jdbc;
        this.dialect = dialect;
        this.parser = parser;
    }

    @Override
    public List<SourceDefinition> findAll() {
        List<SourceDefinition> definitions = new ArrayList<>();
        jdbc.query("SELECT name, definition FROM source_definition ORDER BY name", rs -> {
            String name = rs.getString("name");
            try {
                definitions.add(parser.parseJson(rs.getString("definition"), "stored source '" + name + "'"));
            } catch (RuntimeException e) {
                // A definition that no longer parses -- typically after a downgrade -- must not
                // take down the whole catalogue listing.
                log.error("Stored definition for '{}' could not be parsed and is being skipped: {}",
                        name, e.getMessage());
            }
        });
        return definitions;
    }

    @Override
    public Optional<SourceDefinition> findByName(String name) {
        return jdbc.query("SELECT definition FROM source_definition WHERE name = ?",
                        (rs, n) -> parser.parseJson(rs.getString("definition"), "stored source '" + name + "'"),
                        name)
                .stream().findFirst();
    }

    @Override
    public Optional<Origin> originOf(String name) {
        return jdbc.query("SELECT origin FROM source_definition WHERE name = ?",
                        (rs, n) -> Origin.valueOf(rs.getString("origin")), name)
                .stream().findFirst();
    }

    @Override
    public void save(SourceDefinition definition, Origin origin) {
        Timestamp now = Timestamp.from(Instant.now());
        jdbc.update(dialect.upsertSourceDefinitionSql(),
                definition.name(),
                definition.displayName(),
                origin.name(),
                parser.toJson(definition),
                now,
                now);
    }

    @Override
    public boolean delete(String name) {
        return jdbc.update("DELETE FROM source_definition WHERE name = ?", name) > 0;
    }
}
