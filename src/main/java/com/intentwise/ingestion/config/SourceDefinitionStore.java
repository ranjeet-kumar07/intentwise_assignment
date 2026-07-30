package com.intentwise.ingestion.config;

import com.intentwise.ingestion.config.model.SourceDefinition;

import java.util.List;
import java.util.Optional;

/**
 * Durable storage for registered source definitions.
 *
 * <p>An interface rather than a concrete class so the registry does not depend on the database:
 * the same registry works against JDBC in production and an in-memory map in unit tests.
 */
public interface SourceDefinitionStore {

    /** Origin of a definition, used to decide what classpath seeding is allowed to overwrite. */
    enum Origin {
        /** Shipped with the application under {@code resources/sources/}. */
        BUILTIN,
        /** Registered at run time through the REST API. */
        API
    }

    List<SourceDefinition> findAll();

    Optional<SourceDefinition> findByName(String name);

    Optional<Origin> originOf(String name);

    void save(SourceDefinition definition, Origin origin);

    boolean delete(String name);
}
