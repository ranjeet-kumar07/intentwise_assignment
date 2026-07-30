package com.intentwise.ingestion;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Generic, configuration-driven ingestion service.
 *
 * <p>Point it at an HTTP API by describing that API in YAML or JSON; it works out how to page
 * through it, pulls the data, and persists it. Adding a source requires no Java and no redeploy.
 *
 * @see com.intentwise.ingestion.config.model.SourceDefinition the config contract
 * @see com.intentwise.ingestion.engine.IngestionEngine the run loop
 * @see com.intentwise.ingestion.sink.Sink the destination extension point
 */
@SpringBootApplication
@EnableScheduling
public class IngestionApplication {

    public static void main(String[] args) {
        SpringApplication.run(IngestionApplication.class, args);
    }
}
