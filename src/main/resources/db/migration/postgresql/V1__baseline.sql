-- Baseline schema (PostgreSQL).
--
-- Four tables, one job each:
--   source_definition  the catalogue of registered sources
--   ingestion_run      an audit row per run, written even when the run fails
--   ingested_record    the data, stored as-received
--   source_cursor      the incremental watermark per source

CREATE TABLE source_definition (
    name         VARCHAR(64) PRIMARY KEY,
    display_name VARCHAR(255),
    origin       VARCHAR(16)              NOT NULL,
    definition   JSONB                    NOT NULL,
    created_at   TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
    updated_at   TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now()
);

COMMENT ON COLUMN source_definition.origin IS
    'BUILTIN (shipped on the classpath) or API (registered at run time). Classpath seeding never overwrites API.';

-- Every run is recorded, successful or not. A failed run that leaves no trace is the single most
-- frustrating thing to debug in a pipeline: you cannot tell "never scheduled" from "ran and died".
CREATE TABLE ingestion_run (
    id                UUID PRIMARY KEY,
    source_name       VARCHAR(64)              NOT NULL,
    status            VARCHAR(16)              NOT NULL,
    trigger_type      VARCHAR(16)              NOT NULL,
    started_at        TIMESTAMP WITH TIME ZONE NOT NULL,
    finished_at       TIMESTAMP WITH TIME ZONE,
    duration_ms       BIGINT,
    pages_fetched     INTEGER                  NOT NULL DEFAULT 0,
    http_requests     INTEGER                  NOT NULL DEFAULT 0,
    bytes_downloaded  BIGINT                   NOT NULL DEFAULT 0,
    records_extracted BIGINT                   NOT NULL DEFAULT 0,
    records_new       BIGINT                   NOT NULL DEFAULT 0,
    records_updated   BIGINT                   NOT NULL DEFAULT 0,
    records_unchanged BIGINT                   NOT NULL DEFAULT 0,
    records_failed    BIGINT                   NOT NULL DEFAULT 0,
    cursor_before     VARCHAR(255),
    cursor_after      VARCHAR(255),
    stop_reason       VARCHAR(64),
    error_type        VARCHAR(255),
    error_message     TEXT
);

CREATE INDEX idx_run_source_started ON ingestion_run (source_name, started_at DESC);
CREATE INDEX idx_run_status ON ingestion_run (status);

CREATE TABLE ingested_record (
    id            BIGSERIAL PRIMARY KEY,
    source_name   VARCHAR(64)              NOT NULL,
    natural_key   VARCHAR(512)             NOT NULL,
    content_hash  CHAR(64)                 NOT NULL,
    payload       JSONB                    NOT NULL,
    event_time    TIMESTAMP WITH TIME ZONE,
    first_seen_at TIMESTAMP WITH TIME ZONE NOT NULL,
    last_seen_at  TIMESTAMP WITH TIME ZONE NOT NULL,
    last_run_id   UUID,
    revision      INTEGER                  NOT NULL DEFAULT 1,
    CONSTRAINT uq_record_identity UNIQUE (source_name, natural_key)
);

COMMENT ON COLUMN ingested_record.natural_key IS
    'Identity within the source: the configured id path, or the content hash when the source has no stable id.';
COMMENT ON COLUMN ingested_record.revision IS
    'Incremented only when content_hash actually changes, so re-ingesting unchanged data does not inflate it.';

CREATE INDEX idx_record_source_event ON ingested_record (source_name, event_time DESC);
CREATE INDEX idx_record_source_seen ON ingested_record (source_name, last_seen_at DESC);

-- GIN over the payload makes ad-hoc containment queries against arbitrary source shapes practical.
-- This is the payoff for storing JSONB rather than text: no per-source table, still indexable.
CREATE INDEX idx_record_payload ON ingested_record USING GIN (payload jsonb_path_ops);

CREATE TABLE source_cursor (
    source_name  VARCHAR(64) PRIMARY KEY,
    cursor_value VARCHAR(255)             NOT NULL,
    updated_at   TIMESTAMP WITH TIME ZONE NOT NULL,
    last_run_id  UUID
);
