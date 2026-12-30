-- name: PrepareSpec :exec
INSERT INTO pd_prepared_spec (deployment_id, commit_sha, spec, stored_at)
VALUES ($1, $2, $3, $4)
ON CONFLICT (deployment_id) DO UPDATE
    SET commit_sha = excluded.commit_sha, spec = excluded.spec, stored_at = excluded.stored_at;

-- name: GetPreparedSpec :one
SELECT * FROM pd_prepared_spec WHERE deployment_id = $1;

-- name: DropPreparedSpecs :exec
-- Those of the deployments that are over. What is live keeps its own: it tells whether there was a file. So do those of
-- a rename under way, from which the predecessor is put back.
DELETE FROM pd_prepared_spec p
WHERE NOT EXISTS (SELECT 1 FROM pd_deployment d WHERE d.id = p.deployment_id AND d.status IN ('QUEUED', 'STARTING', 'ACTIVE'))
  AND NOT EXISTS (SELECT 1 FROM pd_rename_swap s WHERE p.deployment_id IN (s.deployment_id, s.predecessor_deployment));

-- name: LastDeployedOfRepository :one
-- What was deployed last of an application, or of the repository under another name. A variant has a file of its own.
SELECT d.id, d.application_name, d.version, d.commit_sha
FROM pd_deployment d
WHERE d.status IN ('ACTIVE', 'DECOMMISSIONED')
  AND d.id <> sqlc.arg(except_id)
  AND (d.application_name = sqlc.arg(application_name)
       OR d.application_name IN (SELECT r.application_name FROM pd_deployment_request r
                                 WHERE r.repo_id = sqlc.arg(repo_id)::text AND COALESCE(r.variant, '') = ''))
ORDER BY d.status, d.seq DESC
LIMIT 1;
