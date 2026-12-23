-- qits-4991: the platform's projects, from their lifecycle events, newest per slug by occurred_at
-- then event_id. present = false is a tombstone (ProjectDeleted). qits-dns keeps the same table from
-- the same events, so both compose the same names.
CREATE TABLE pd_project (
    slug                  varchar(63)  PRIMARY KEY,
    project_id            varchar(255) NOT NULL,
    present               boolean      NOT NULL,
    supports_environments boolean      NOT NULL,
    event_id              varchar(255) NOT NULL,
    occurred_at           timestamptz  NOT NULL
);
CREATE INDEX ix_pd_project_project_id ON pd_project (project_id);
