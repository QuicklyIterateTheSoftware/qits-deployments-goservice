-- qits-4323: every database is on the private server. The public server is retired.

-- Stale Postgres claims on the public server. They belong to retired applications whose
-- databases exist on neither server.
DELETE FROM pd_resource
WHERE resource_type IN ('postgresql', 'postgresql-monitor')
  AND server = 'public';

-- Idp-client rows carried 'public' only as a default. The column no longer chooses a server.
UPDATE pd_resource SET server = 'private' WHERE server <> 'private';

ALTER TABLE pd_resource ALTER COLUMN server SET DEFAULT 'private';
ALTER TABLE pd_resource DROP CONSTRAINT IF EXISTS ck_pd_resource_server;
ALTER TABLE pd_resource ADD CONSTRAINT ck_pd_resource_server CHECK (server = 'private');
