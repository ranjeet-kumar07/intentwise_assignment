package com.intentwise.ingestion.config;

import com.intentwise.ingestion.config.SourceDefinitionStore.Origin;
import com.intentwise.ingestion.config.model.SourceDefinition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.core.io.Resource;
import org.springframework.core.io.support.PathMatchingResourcePatternResolver;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.InputStream;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;

/**
 * The service's catalogue of sources: validates definitions, persists them, and seeds the ones
 * that ship with the application.
 *
 * <p>Seeding rules are conservative. On startup, every {@code classpath:sources/*.yaml} is loaded
 * and written back with origin {@code BUILTIN}, so shipped demo sources stay in sync with the jar.
 * A definition whose stored origin is {@code API} is never overwritten — an operator's edit outlives
 * a redeploy, which is the behaviour you want the first time someone tweaks a page size in prod at
 * 2am and then the service restarts.
 */
@Service
public class SourceRegistry {

    private static final Logger log = LoggerFactory.getLogger(SourceRegistry.class);
    private static final String SEED_LOCATION = "classpath:sources/*.y*ml";

    private final SourceDefinitionStore store;
    private final SourceDefinitionParser parser;
    private final SourceDefinitionValidator validator;

    public SourceRegistry(SourceDefinitionStore store,
                          SourceDefinitionParser parser,
                          SourceDefinitionValidator validator) {
        this.store = store;
        this.parser = parser;
        this.validator = validator;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void seedBuiltInSources() {
        Resource[] resources;
        try {
            resources = new PathMatchingResourcePatternResolver().getResources(SEED_LOCATION);
        } catch (IOException e) {
            log.warn("Could not scan {} for built-in source definitions: {}", SEED_LOCATION, e.getMessage());
            return;
        }
        int seeded = 0;
        for (Resource resource : resources) {
            String origin = "classpath:sources/" + resource.getFilename();
            try (InputStream in = resource.getInputStream()) {
                SourceDefinition def = parser.parseYaml(in, origin);
                validator.validate(def);
                if (store.originOf(def.name()).orElse(Origin.BUILTIN) == Origin.API) {
                    log.info("Skipping built-in seed for '{}': an API-registered definition takes precedence",
                            def.name());
                    continue;
                }
                store.save(def, Origin.BUILTIN);
                seeded++;
            } catch (Exception e) {
                // One bad shipped file must not stop the service from starting with the rest.
                log.error("Failed to load built-in source from {}: {}", origin, e.getMessage());
            }
        }
        log.info("Source registry ready: {} built-in definition(s) seeded, {} total registered",
                seeded, store.findAll().size());
    }

    /** Validates and persists a definition submitted through the API. */
    public SourceDefinition register(SourceDefinition definition) {
        validator.validate(definition);
        store.save(definition, Origin.API);
        log.info("Registered source '{}' ({} pagination, {} auth)",
                definition.name(), definition.pagination().type(), definition.auth().type());
        return definition;
    }

    public List<SourceDefinition> list() {
        return store.findAll().stream()
                .sorted(Comparator.comparing(SourceDefinition::name))
                .toList();
    }

    public Optional<SourceDefinition> find(String name) {
        return store.findByName(name);
    }

    /** @throws UnknownSourceException when no source with that name is registered */
    public SourceDefinition require(String name) {
        return store.findByName(name).orElseThrow(() -> new UnknownSourceException(name));
    }

    public boolean delete(String name) {
        boolean removed = store.delete(name);
        if (removed) {
            log.info("Deleted source '{}'", name);
        }
        return removed;
    }

    /** Thrown when a caller references a source that is not registered. */
    public static class UnknownSourceException extends RuntimeException {
        public UnknownSourceException(String name) {
            super("No source registered with name '%s'".formatted(name));
        }
    }
}
