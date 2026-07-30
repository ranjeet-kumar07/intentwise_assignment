package com.intentwise.ingestion.persistence;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Locale;

/**
 * Selects the SQL dialect by asking the database what it is.
 *
 * <p>Detected from JDBC metadata rather than from a Spring profile, so the dialect cannot disagree
 * with the database actually connected — starting the app with the H2 profile against a PostgreSQL
 * URL would otherwise produce MERGE statements Postgres rejects, at the first write rather than at
 * startup.
 */
@Configuration
public class PersistenceConfig {

    private static final Logger log = LoggerFactory.getLogger(PersistenceConfig.class);

    @Bean
    public SqlDialect sqlDialect(DataSource dataSource) {
        String product = detectProduct(dataSource);
        if (product.contains("postgres")) {
            log.info("Using PostgreSQL dialect (detected '{}')", product);
            return new PostgresDialect();
        }
        if (product.contains("h2")) {
            log.info("Using H2 dialect (detected '{}')", product);
            return new H2Dialect();
        }
        throw new IllegalStateException(
                ("Unsupported database '%s'. This service ships dialects for PostgreSQL and H2; "
                        + "add a SqlDialect implementation to support another.").formatted(product));
    }

    private String detectProduct(DataSource dataSource) {
        try (Connection connection = dataSource.getConnection()) {
            return connection.getMetaData().getDatabaseProductName().toLowerCase(Locale.ROOT);
        } catch (SQLException e) {
            throw new IllegalStateException("Could not determine the database product for dialect selection", e);
        }
    }
}
