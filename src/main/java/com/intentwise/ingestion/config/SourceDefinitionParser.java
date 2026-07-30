package com.intentwise.ingestion.config;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.exc.UnrecognizedPropertyException;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import com.intentwise.ingestion.config.model.SourceDefinition;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.io.InputStream;
import java.util.List;

/**
 * Reads source definitions from YAML or JSON.
 *
 * <p>Deliberately uses its own {@link ObjectMapper} rather than the application's shared one. The
 * shared mapper is tuned for tolerant HTTP request handling; config parsing wants the opposite —
 * unknown properties are errors, so that {@code recordPath} instead of {@code recordsPath} is
 * caught here rather than producing a run that silently ingests the wrong thing.
 */
@Component
public class SourceDefinitionParser {

    private final ObjectMapper yaml = strict(new ObjectMapper(new YAMLFactory()));
    private final ObjectMapper json = strict(new ObjectMapper());

    private static ObjectMapper strict(ObjectMapper mapper) {
        return mapper
                .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                .enable(MapperFeature.ACCEPT_CASE_INSENSITIVE_ENUMS)
                .disable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES);
    }

    public SourceDefinition parseYaml(InputStream in, String origin) {
        try {
            return yaml.readValue(in, SourceDefinition.class);
        } catch (IOException e) {
            throw wrap(origin, e);
        }
    }

    public SourceDefinition parseJson(String body, String origin) {
        try {
            return json.readValue(body, SourceDefinition.class);
        } catch (IOException e) {
            throw wrap(origin, e);
        }
    }

    /** Serialises a definition for storage. Credential fields still hold {@code ${env:…}} references. */
    public String toJson(SourceDefinition def) {
        try {
            return json.writeValueAsString(def);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialise source definition " + def.name(), e);
        }
    }

    private ParseException wrap(String origin, Exception e) {
        Throwable cause = e.getCause() != null && e.getCause() instanceof IllegalArgumentException ? e.getCause() : e;
        if (e instanceof UnrecognizedPropertyException upe) {
            return new ParseException("%s: unknown property '%s'. Known properties here: %s"
                    .formatted(origin, upe.getPropertyName(), List.copyOf(upe.getKnownPropertyIds())), e);
        }
        return new ParseException("%s: %s".formatted(origin, cause.getMessage()), e);
    }

    /** Thrown when a definition document is malformed or contains an unrecognised field. */
    public static class ParseException extends RuntimeException {
        public ParseException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
