-- qits-5120: a declared endpoint of a deployed release is open unless a person has refused it. Only a
-- refusal in pd_endpoint_decision counts from here on. The approvals stay, and so do waiting_endpoints
-- and replaces_deployment_id, which nothing reads any more: the deployer before this one needs them
-- when it is put back.

-- A path that waited was never served, so it does not count as one that keeps its place: the limits
-- are checked before the next reconciliation opens it.
UPDATE pd_endpoint p SET deployed = false
WHERE kind = 'https' AND deployed AND refused IS NULL
  AND NOT EXISTS (SELECT 1 FROM pd_endpoint_decision d WHERE d.endpoint_id = p.id);

-- What was held for a port alone is deployed by the start of this deployer, as what a restart left:
-- the newest of each application, unless something later has been deployed or asked for since.
WITH held AS (
    SELECT DISTINCT ON (application_name, environment_id)
           id, seq, application_name, environment_id, version, causation_id, created_at, replaces_deployment_id,
           gen_random_uuid()::text AS new_deployment_id
    FROM pd_deployment_request
    WHERE waiting_endpoints IS NOT NULL AND NOT deploy_hold AND gate_settled_at IS NULL AND quality_gate <> 'MET'
      AND environment_id IS NOT NULL
    ORDER BY application_name, environment_id, seq DESC
), runs AS (
    SELECT * FROM held h
    WHERE NOT EXISTS (
              SELECT 1 FROM pd_deployment d
              WHERE d.application_name = h.application_name AND d.environment_id = h.environment_id
                AND d.created_at > h.created_at AND d.status <> 'FAILED')
      AND NOT EXISTS (
              SELECT 1 FROM pd_deployment_request r
              WHERE r.application_name = h.application_name AND r.environment_id = h.environment_id AND r.seq > h.seq)
      AND (h.replaces_deployment_id IS NULL OR EXISTS (
              SELECT 1 FROM pd_deployment d WHERE d.id = h.replaces_deployment_id AND d.status = 'ACTIVE'))
), queued AS (
    INSERT INTO pd_deployment (id, application_name, environment_id, status, created_at, causation_id, version)
    SELECT new_deployment_id, application_name, environment_id, 'QUEUED', now(), causation_id, version
    FROM runs
)
UPDATE pd_deployment_request r
SET quality_gate = 'MET', gate_settled_at = now(), gate_detail = 'a published port waits for nobody any more (qits-5120)',
    -- a redeploy or a rollback has no request of its own
    deployment_id = CASE WHEN runs.replaces_deployment_id IS NULL THEN runs.new_deployment_id END
FROM runs
WHERE r.id = runs.id;

UPDATE pd_deployment_request
SET gate_settled_at = now(), gate_detail = 'not deployed: something later has taken its place'
WHERE waiting_endpoints IS NOT NULL AND NOT deploy_hold AND gate_settled_at IS NULL AND quality_gate <> 'MET';

-- A release that was held itself stays held for that alone.
UPDATE pd_deployment_request
SET gate_detail = split_part(gate_detail, ', and held until a person approves', 1)
WHERE waiting_endpoints IS NOT NULL AND deploy_hold AND gate_settled_at IS NULL AND quality_gate <> 'MET';
