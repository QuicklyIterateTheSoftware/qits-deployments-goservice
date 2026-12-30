-- Backup plan reads across all active deployments and their latest release requests.

-- name: ListActiveDeploymentsForBackupPlan :many
SELECT DISTINCT ON (d.environment_id, d.application_name)
       d.id,
       d.application_name,
       d.environment_id,
       COALESCE(e.name, '') AS environment_name,
       d.version,
       d.commit_sha,
       p.spec AS prepared_spec
FROM pd_deployment d
LEFT JOIN pd_environment e ON e.id = d.environment_id
LEFT JOIN pd_prepared_spec p ON p.deployment_id = d.id
WHERE d.status = 'ACTIVE'
ORDER BY d.environment_id, d.application_name, d.seq DESC;

-- name: ListDeploymentRequestsForBackupPlan :many
SELECT id, application_name, environment_id, version, commit_sha, repo_id, repo_name, project_id, variant, deployment_id, seq
FROM pd_deployment_request
WHERE application_name = ANY($1::text[])
ORDER BY seq DESC;
