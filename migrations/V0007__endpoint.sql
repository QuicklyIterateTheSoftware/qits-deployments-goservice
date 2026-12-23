-- qits-5002: the public endpoints that services declare in .config/qits/endpoints.yml.

-- What the file of one release says. A release without the file has the row too, with no endpoints:
-- no row means that the file was never asked for.
CREATE TABLE pd_endpoint_declaration (
    application_name varchar(64)  NOT NULL,
    version          varchar(64)  NOT NULL,
    endpoints        jsonb        NOT NULL,
    -- why the file declares nothing: it is invalid, or it could not be read (unread)
    refused          text,
    unread           boolean      NOT NULL,
    read_at          timestamptz  NOT NULL,
    PRIMARY KEY (application_name, version)
);

-- One endpoint of an application, across its releases: the version is deliberately not here. Any
-- change of what the unique constraint names is another endpoint, and an endpoint that is no longer
-- deployed is deleted.
CREATE TABLE pd_endpoint (
    id               varchar(36)  PRIMARY KEY,
    environment_id   varchar(255) NOT NULL REFERENCES pd_environment (id) ON DELETE CASCADE,
    project_slug     varchar(63)  NOT NULL,
    application_name varchar(64)  NOT NULL,
    kind             varchar(8)   NOT NULL CHECK (kind IN ('https', 'port')),
    -- https: the path prefix, /join; port: <port>/<protocol>, 27812/udp
    target           varchar(255) NOT NULL,
    cookies          text[]       NOT NULL, -- sorted
    -- false: declared by a release that is not deployed (yet)
    deployed         boolean      NOT NULL,
    -- why the application does not have it; null: it does, once deployed
    refused          text,
    declared_at      timestamptz  NOT NULL,
    CONSTRAINT uq_pd_endpoint UNIQUE (environment_id, project_slug, application_name, kind, target, cookies)
);
-- Every application publishes on the same host, so a port has one owner in all of them.
CREATE UNIQUE INDEX uq_pd_endpoint_port ON pd_endpoint (target)
    WHERE kind = 'port' AND deployed AND refused IS NULL;
CREATE UNIQUE INDEX uq_pd_endpoint_path ON pd_endpoint (environment_id, project_slug, target)
    WHERE kind = 'https' AND deployed AND refused IS NULL;
