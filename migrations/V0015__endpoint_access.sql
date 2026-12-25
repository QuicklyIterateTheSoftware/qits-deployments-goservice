-- qits-5197: who may reach a path. open: anybody; key: only a request with a valid download key, which
-- the public ingress checks. issuer: the release of the application declares `issuer: true`, so the
-- ingress takes its download-key lines. Neither is part of what makes it this endpoint: a release that
-- changes only them updates the row. A port has neither, and stays open and no issuer.
-- The deployer before this one writes rows without them, which then are open and no issuer.
ALTER TABLE pd_endpoint
    ADD COLUMN access varchar(4) NOT NULL DEFAULT 'open' CHECK (access IN ('open', 'key')),
    ADD COLUMN issuer boolean    NOT NULL DEFAULT false;
