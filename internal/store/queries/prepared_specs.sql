-- name: PrepareSpec :exec
INSERT INTO pd_prepared_spec (deployment_id, commit_sha, spec, stored_at)
VALUES ($1, $2, $3, $4)
ON CONFLICT (deployment_id) DO UPDATE
    SET commit_sha = excluded.commit_sha, spec = excluded.spec, stored_at = excluded.stored_at;

-- name: GetPreparedSpec :one
SELECT * FROM pd_prepared_spec WHERE deployment_id = $1;

-- name: DropPreparedSpecs :exec
-- Those of the deployments that are over.
DELETE FROM pd_prepared_spec p
WHERE NOT EXISTS (SELECT 1 FROM pd_deployment d WHERE d.id = p.deployment_id AND d.status IN ('QUEUED', 'STARTING'));
