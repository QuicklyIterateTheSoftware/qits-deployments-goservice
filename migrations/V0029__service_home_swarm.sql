-- The swarm at nodes-control that a service runs in (qits-5935). Empty is the platform's own, which this deployer
-- finds out itself, and which is where every service was before this column.
ALTER TABLE pd_service_home ADD COLUMN IF NOT EXISTS swarm varchar(255) NOT NULL DEFAULT '';
