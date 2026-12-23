-- qits-5003: a person approves each new public endpoint.

-- A person's answer to one endpoint. An endpoint without a row waits. The answer goes with its
-- endpoint: one that is no longer deployed has none.
CREATE TABLE pd_endpoint_decision (
    endpoint_id varchar(36)  PRIMARY KEY REFERENCES pd_endpoint (id) ON DELETE CASCADE,
    approved    boolean      NOT NULL, -- false: refused
    decided_by  text         NOT NULL,
    decided_at  timestamptz  NOT NULL
);

-- waiting_endpoints: the published ports (pd_endpoint.id) this request was held for, null when it
-- was not. Only a person ends such a hold.
-- replaces_deployment_id: the request is a held redeploy or rollback of this deployment.
ALTER TABLE pd_deployment_request
    ADD COLUMN waiting_endpoints text[],
    ADD COLUMN replaces_deployment_id varchar(255);

-- The two ports that were public before anybody had to approve one, where they are deployed. A
-- platform or environment that deploys them later has them approved by endpoints.approvedByRule.
INSERT INTO pd_endpoint (id, environment_id, project_slug, application_name, kind, target, cookies, deployed, declared_at)
SELECT gen_random_uuid()::text, e.id, 'qits', p.application_name, 'port', p.target, '{}', true, now()
FROM (VALUES ('qits-public', '443/tcp'), ('qits-gateway', '47812/udp')) AS p (application_name, target)
CROSS JOIN pd_environment e
WHERE EXISTS (
    SELECT 1 FROM pd_deployment d
    WHERE d.application_name = p.application_name AND d.environment_id = e.id AND d.status = 'ACTIVE')
ON CONFLICT DO NOTHING;
INSERT INTO pd_endpoint_decision (endpoint_id, approved, decided_by, decided_at)
SELECT id, true, 'qits-5003', now()
FROM pd_endpoint
WHERE project_slug = 'qits' AND kind = 'port'
  AND (application_name, target) IN (('qits-public', '443/tcp'), ('qits-gateway', '47812/udp'));

-- What was read so far does not say which ports a release publishes, so it would end the approvals
-- above. Without a row the application keeps what it has until its next deployment reads the file.
DELETE FROM pd_endpoint_declaration;
