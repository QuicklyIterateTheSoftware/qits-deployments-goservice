-- qits-5297: the ask (pd_owed_release.id) that a request belongs to. NULL for one of a release off the bus.
ALTER TABLE pd_deployment_request ADD COLUMN owed_id varchar(255);
-- What is on record for an ask is read at each of its attempts.
CREATE INDEX idx_pd_deployment_request_owed ON pd_deployment_request (owed_id) WHERE owed_id IS NOT NULL;
