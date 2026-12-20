-- Consolidated post-V33 PostgreSQL DDL for qits_deployments (Java Flyway V1..V33).
-- Fully idempotent so Go can adopt the live Java-migrated database without touching existing rows,
-- while initializing identical tables, constraints, and indexes on fresh test databases.

CREATE TABLE IF NOT EXISTS pd_environment (
    id           varchar(255)             NOT NULL PRIMARY KEY,
    name         varchar(64)              NOT NULL,
    network      varchar(255)             NOT NULL,
    designated   boolean                  NOT NULL DEFAULT false,
    created_at   timestamp(6) with time zone NOT NULL,
    causation_id uuid,
    CONSTRAINT uq_pd_environment_name UNIQUE (name)
);

CREATE TABLE IF NOT EXISTS pd_service (
    id               varchar(255)             NOT NULL PRIMARY KEY,
    name             varchar(64)              NOT NULL,
    branch           varchar(255),
    available_on_env boolean                  NOT NULL,
    health_path      varchar(255),
    created_at       timestamp(6) with time zone NOT NULL,
    causation_id     uuid,
    CONSTRAINT uq_pd_service_name UNIQUE (name)
);

CREATE TABLE IF NOT EXISTS pd_service_link (
    id             varchar(255)             NOT NULL PRIMARY KEY,
    service_id     varchar(255)             NOT NULL,
    environment_id varchar(255)             NOT NULL,
    created_at     timestamp(6) with time zone NOT NULL,
    CONSTRAINT fk_pd_service_link_service FOREIGN KEY (service_id) REFERENCES pd_service (id),
    CONSTRAINT fk_pd_service_link_environment FOREIGN KEY (environment_id) REFERENCES pd_environment (id),
    CONSTRAINT uq_pd_service_link UNIQUE (service_id, environment_id)
);

CREATE INDEX IF NOT EXISTS idx_pd_service_link_environment
    ON pd_service_link (environment_id);

CREATE TABLE IF NOT EXISTS pd_deployment (
    id                  varchar(255)             NOT NULL PRIMARY KEY,
    application_name    varchar(64)              NOT NULL,
    environment_id      varchar(255),
    commit_sha          varchar(64),
    run_id              varchar(255),
    status              varchar(32)              NOT NULL,
    container_name      varchar(255),
    detail              text,
    created_at          timestamp(6) with time zone NOT NULL,
    finished_at         timestamp(6) with time zone,
    seq                 bigint                   GENERATED ALWAYS AS IDENTITY,
    causation_id        uuid,
    routes              text,
    upstream_port       integer,
    navigation_label    varchar(64),
    navigation_position integer,
    browser_host        varchar(63),
    navigation_entries  text,
    api_docs            varchar(255),
    version             varchar(64),
    interrupted         boolean                  NOT NULL DEFAULT false,
    retired_settings    text
);

CREATE INDEX IF NOT EXISTS idx_pd_deployment_application_name
    ON pd_deployment (application_name);
CREATE INDEX IF NOT EXISTS idx_pd_deployment_environment_id
    ON pd_deployment (environment_id);
CREATE INDEX IF NOT EXISTS idx_pd_deployment_created_at
    ON pd_deployment (created_at);
CREATE INDEX IF NOT EXISTS idx_pd_deployment_version
    ON pd_deployment (application_name, version);

CREATE TABLE IF NOT EXISTS pd_resource (
    id                  varchar(255)             NOT NULL PRIMARY KEY,
    application_name    varchar(64)              NOT NULL,
    environment_name    varchar(64),
    resource_name       varchar(64)              NOT NULL,
    resource_type       varchar(32)              NOT NULL,
    database_name       varchar(64),
    role_name           varchar(64),
    password            varchar(128)             NOT NULL,
    created_at          timestamp(6) with time zone NOT NULL,
    last_provisioned_at timestamp(6) with time zone,
    client_id           varchar(128),
    server              varchar(16)              NOT NULL DEFAULT 'public',
    CONSTRAINT uq_pd_resource UNIQUE NULLS NOT DISTINCT (application_name, environment_name, resource_name),
    CONSTRAINT ck_pd_resource_server CHECK (server IN ('public', 'private'))
);

CREATE INDEX IF NOT EXISTS idx_pd_resource_database_name
    ON pd_resource (database_name);
CREATE INDEX IF NOT EXISTS idx_pd_resource_client_id
    ON pd_resource (client_id);

CREATE TABLE IF NOT EXISTS pd_deployment_request (
    id                           varchar(255)             NOT NULL PRIMARY KEY,
    causation_id                 uuid,
    application_name             varchar(64)              NOT NULL,
    version                      varchar(64)              NOT NULL,
    environment_id               varchar(255),
    package_name                 varchar(255),
    repo_id                      varchar(255),
    project_id                   varchar(255),
    quality_gate                 varchar(32)              NOT NULL,
    gate_detail                  text,
    deployment_id                varchar(255),
    created_at                   timestamp(6) with time zone NOT NULL,
    gate_settled_at              timestamp(6) with time zone,
    seq                          bigint                   GENERATED ALWAYS AS IDENTITY,
    priority                     varchar(32),
    variant                      varchar(64),
    deploy_hold                  boolean                  NOT NULL DEFAULT false,
    release_request_qualified_id text,
    approved_by                  text,
    approved_at                  timestamp(6) with time zone,
    declined_by                  text,
    declined_at                  timestamp(6) with time zone,
    declared_variants            text,
    hold_issue                   text,
    hold_issue_resolved_at       timestamp(6) with time zone,
    repo_name                    varchar(255),
    refusal_announced_at         timestamp(6) with time zone
);

CREATE INDEX IF NOT EXISTS idx_pd_deployment_request_application
    ON pd_deployment_request (application_name);
CREATE INDEX IF NOT EXISTS idx_pd_deployment_request_deployment
    ON pd_deployment_request (deployment_id);
CREATE INDEX IF NOT EXISTS idx_pd_deployment_request_environment
    ON pd_deployment_request (environment_id);

CREATE TABLE IF NOT EXISTS pd_owed_release (
    id                           varchar(255)             NOT NULL PRIMARY KEY,
    causation_id                 uuid,
    event_id                     varchar(255)             NOT NULL,
    application_name             varchar(64)              NOT NULL,
    version                      varchar(64)              NOT NULL,
    package_name                 varchar(255),
    repo_id                      varchar(255),
    project_id                   varchar(255),
    repo_name                    varchar(255),
    run_id                       varchar(255),
    accepted_by                  varchar(255),
    accepted_at                  timestamp(6) with time zone NOT NULL,
    attempts                     integer                  NOT NULL DEFAULT 0,
    settled_at                   timestamp(6) with time zone,
    outcome                      varchar(32),
    detail                       text,
    seq                          bigint                   GENERATED ALWAYS AS IDENTITY,
    priority                     varchar(32),
    deploy_hold                  boolean                  NOT NULL DEFAULT false,
    release_request_qualified_id text
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_pd_owed_release_event
    ON pd_owed_release (event_id);
CREATE INDEX IF NOT EXISTS idx_pd_owed_release_owed
    ON pd_owed_release (seq) WHERE settled_at IS NULL;

CREATE TABLE IF NOT EXISTS pd_setting (
    id               varchar(255)             NOT NULL PRIMARY KEY,
    application_name varchar(64)              NOT NULL,
    environment_name varchar(64)              NOT NULL,
    setting_key      varchar(255)             NOT NULL,
    value            text                     NOT NULL,
    secret           boolean                  NOT NULL,
    updated_at       timestamp(6) with time zone NOT NULL,
    updated_by       text,
    CONSTRAINT uq_pd_setting UNIQUE (application_name, environment_name, setting_key)
);

CREATE TABLE IF NOT EXISTS pd_decommission (
    id                uuid                     NOT NULL PRIMARY KEY,
    application_name  varchar(64)              NOT NULL,
    environment_id    varchar(255),
    actor             text,
    decommissioned_at timestamp(6) with time zone NOT NULL,
    repositories      jsonb                    NOT NULL,
    purge_outcome     varchar(16)              NOT NULL,
    removed           jsonb,
    failure_detail    text,
    causation_id      uuid
);

CREATE INDEX IF NOT EXISTS idx_pd_decommission_application
    ON pd_decommission (application_name);

CREATE TABLE IF NOT EXISTS pd_database_move (
    id                varchar(36)              NOT NULL PRIMARY KEY,
    batch_id          varchar(36)              NOT NULL,
    application_name  varchar(64)              NOT NULL,
    environment_name  varchar(64)              NOT NULL,
    resource_name     varchar(64)              NOT NULL,
    source_server     varchar(16)              NOT NULL,
    source_database   varchar(64)              NOT NULL,
    target_server     varchar(16)              NOT NULL,
    target_database   varchar(64)              NOT NULL,
    spec_server       varchar(16),
    spec_database     varchar(64),
    kept_database     varchar(64),
    origin            varchar(16)              NOT NULL,
    requested_by      text,
    state             varchar(32)              NOT NULL,
    service_name      varchar(255),
    service_replicas  integer,
    source_counts     jsonb,
    target_counts     jsonb,
    detail            text,
    created_at        timestamp(6) with time zone NOT NULL,
    started_at        timestamp(6) with time zone,
    finished_at       timestamp(6) with time zone,
    drop_after        timestamp(6) with time zone,
    dropped_at        timestamp(6) with time zone,
    source_bytes      bigint,
    target_free_bytes bigint,
    volume_free_bytes bigint,
    deployment_id     varchar(36)
);

CREATE INDEX IF NOT EXISTS idx_pd_database_move_application
    ON pd_database_move (application_name);
CREATE INDEX IF NOT EXISTS idx_pd_database_move_state
    ON pd_database_move (state);
CREATE INDEX IF NOT EXISTS idx_pd_database_move_deployment
    ON pd_database_move (deployment_id);

CREATE TABLE IF NOT EXISTS pd_egress_declaration (
    id               text                     NOT NULL PRIMARY KEY,
    application_name varchar(64)              NOT NULL,
    version          varchar(64)              NOT NULL,
    routes           jsonb,
    refused          text,
    read_at          timestamp(6) with time zone NOT NULL,
    CONSTRAINT uq_pd_egress_declaration UNIQUE (application_name, version)
);

CREATE TABLE IF NOT EXISTS pd_egress_grant_table (
    id           text                     NOT NULL PRIMARY KEY,
    version      bigint                   NOT NULL,
    content_hash text                     NOT NULL,
    body         jsonb                    NOT NULL,
    built_at     timestamp(6) with time zone NOT NULL
);

CREATE TABLE IF NOT EXISTS pd_publish_owner (
    id               text                     NOT NULL PRIMARY KEY,
    environment_id   text                     NOT NULL,
    port_key         varchar(16)              NOT NULL,
    application_name varchar(64)              NOT NULL,
    yielded_by       varchar(64)              NOT NULL,
    recorded_at      timestamp(6) with time zone NOT NULL,
    CONSTRAINT uq_pd_publish_owner UNIQUE (environment_id, port_key)
);

CREATE TABLE IF NOT EXISTS pd_public_declaration (
    id               text                     NOT NULL PRIMARY KEY,
    application_name varchar(64)              NOT NULL,
    version          varchar(64)              NOT NULL,
    claims           jsonb,
    refused          text,
    read_at          timestamp(6) with time zone NOT NULL,
    CONSTRAINT uq_pd_public_declaration UNIQUE (application_name, version)
);

CREATE TABLE IF NOT EXISTS pd_public_claim_table (
    id           text                     NOT NULL PRIMARY KEY,
    version      bigint                   NOT NULL,
    content_hash text                     NOT NULL,
    body         jsonb                    NOT NULL,
    built_at     timestamp(6) with time zone NOT NULL
);
