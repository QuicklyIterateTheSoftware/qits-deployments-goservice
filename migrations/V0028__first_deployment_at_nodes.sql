-- The first deployments of a new platform through nodes-control (qits-5767).

-- The value of the application label by which nodes-control finds the service of a takeover that is under way.
-- Every try has to say the same one. NULL when none is, or when a version before this began it.
ALTER TABLE pd_service_home ADD COLUMN IF NOT EXISTS takeover_key varchar(255);

-- What a deployment that replaces a hand-started service has read of its release, stored before that service
-- goes, as it may be the git host. It has what the deployments.yml says, and so no secret.
CREATE TABLE IF NOT EXISTS pd_prepared_spec (
    deployment_id varchar(255) PRIMARY KEY,
    commit_sha    varchar(255) NOT NULL,
    spec          jsonb        NOT NULL,
    stored_at     timestamptz  NOT NULL
);
