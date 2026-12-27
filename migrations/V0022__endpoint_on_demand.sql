-- qits-5479, qits-5395: the application opens this path itself, for as long as somebody needs it. That the
-- public ingress does not have it live is then no fault. As the access, it is not part of what makes it
-- this endpoint: a release that changes only it updates the row. A port is never on demand.
-- The deployer before this one writes rows without it, and the next reconciliation sets it again.
ALTER TABLE pd_endpoint ADD COLUMN on_demand boolean NOT NULL DEFAULT false;
