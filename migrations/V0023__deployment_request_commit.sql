-- qits-5523: the commit a release was made from, so that a held one can still be read once the git host
-- has deleted its tag. NULL while it is not known: for a request from before this, until the deployer has
-- asked the git host, and for good when the tag was gone by then.
-- The deployer before this one writes rows without it, and the next one fills it in while they are held.
ALTER TABLE pd_deployment_request ADD COLUMN commit_sha text;
