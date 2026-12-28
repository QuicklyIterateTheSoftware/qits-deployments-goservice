-- name: ListSettings :many
SELECT id, application_name, environment_name, setting_key, value, secret, updated_at, updated_by
FROM pd_setting
WHERE ($1::text = '' OR application_name = $1)
  AND ($2::text = '' OR environment_name = $2)
ORDER BY application_name ASC, environment_name ASC, setting_key ASC;

-- name: GetSetting :one
SELECT id, application_name, environment_name, setting_key, value, secret, updated_at, updated_by
FROM pd_setting
WHERE application_name = $1 AND environment_name = $2 AND setting_key = $3;

-- name: UpsertSetting :one
INSERT INTO pd_setting (id, application_name, environment_name, setting_key, value, secret, updated_at, updated_by)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
ON CONFLICT (application_name, environment_name, setting_key)
DO UPDATE SET value = EXCLUDED.value, secret = EXCLUDED.secret, updated_at = EXCLUDED.updated_at, updated_by = EXCLUDED.updated_by
RETURNING id, application_name, environment_name, setting_key, value, secret, updated_at, updated_by;

-- name: DeleteSetting :execrows
DELETE FROM pd_setting
WHERE application_name = $1 AND environment_name = $2 AND setting_key = $3;

-- name: DeleteSettingUnchanged :execrows
-- One statement, so a value that is set at the same time is never the one that goes.
DELETE FROM pd_setting
WHERE application_name = $1 AND environment_name = $2 AND setting_key = $3 AND updated_at = $4;

-- name: ListDatabaseClaims :many
SELECT database_name, application_name, environment_name, resource_name, role_name, server
FROM pd_resource
WHERE resource_type = 'postgresql' AND database_name IS NOT NULL
ORDER BY database_name ASC, application_name ASC, environment_name ASC NULLS FIRST;

-- name: ListIdpClientClaims :many
SELECT client_id, application_name, environment_name, created_at
FROM pd_resource
WHERE resource_type = 'idp-client'
ORDER BY client_id ASC;

-- name: ListResourcesForAppAndEnv :many
SELECT id, application_name, environment_name, resource_name, resource_type, database_name, role_name, password, created_at, last_provisioned_at, client_id, server
FROM pd_resource
WHERE application_name = $1 AND environment_name = $2
ORDER BY resource_name ASC;

-- name: ListDeploymentsByEnvironment :many
SELECT id, application_name, environment_id, commit_sha, run_id, status, container_name, detail,
       created_at, finished_at, seq, causation_id, routes, upstream_port, navigation_label,
       navigation_position, browser_host, navigation_entries, api_docs, version, interrupted, retired_settings, owed_id,
       rollback_floor, rollback_floor_reason
FROM pd_deployment
WHERE environment_id = $1
ORDER BY seq DESC;

-- name: ListAllDeploymentsDesc :many
SELECT id, application_name, environment_id, commit_sha, run_id, status, container_name, detail,
       created_at, finished_at, seq, causation_id, routes, upstream_port, navigation_label,
       navigation_position, browser_host, navigation_entries, api_docs, version, interrupted, retired_settings, owed_id,
       rollback_floor, rollback_floor_reason
FROM pd_deployment
ORDER BY seq DESC;

-- name: ListDeploymentsByApplicationNamesDesc :many
SELECT id, application_name, environment_id, commit_sha, run_id, status, container_name, detail,
       created_at, finished_at, seq, causation_id, routes, upstream_port, navigation_label,
       navigation_position, browser_host, navigation_entries, api_docs, version, interrupted, retired_settings, owed_id,
       rollback_floor, rollback_floor_reason
FROM pd_deployment
WHERE application_name = ANY($1::text[])
ORDER BY seq DESC;

-- name: ListDeploymentsByIDs :many
SELECT id, application_name, environment_id, commit_sha, run_id, status, container_name, detail,
       created_at, finished_at, seq, causation_id, routes, upstream_port, navigation_label,
       navigation_position, browser_host, navigation_entries, api_docs, version, interrupted, retired_settings, owed_id,
       rollback_floor, rollback_floor_reason
FROM pd_deployment
WHERE id = ANY($1::text[]);

-- name: ListDecommissionsByAppAndEnv :many
SELECT id, application_name, environment_id, actor, decommissioned_at, repositories, purge_outcome, removed, failure_detail, causation_id
FROM pd_decommission
WHERE application_name = $1 AND environment_id = $2
ORDER BY decommissioned_at ASC, id ASC;

-- name: ListRepoIDsByRepoNameFromOwed :many
SELECT DISTINCT repo_id
FROM pd_owed_release
WHERE repo_name = $1 AND repo_id IS NOT NULL;

-- name: ListRepoIDsByRepoNameFromRequests :many
SELECT DISTINCT repo_id
FROM pd_deployment_request
WHERE repo_name = $1 AND repo_id IS NOT NULL;

-- name: ListAppNamesForRepoFromOwed :many
SELECT DISTINCT application_name
FROM pd_owed_release
WHERE repo_name = $1 OR repo_id = $1;

-- name: ListAppNamesForRepoFromRequests :many
SELECT DISTINCT application_name
FROM pd_deployment_request
WHERE repo_name = $1 OR repo_id = $1 OR repo_id = ANY($2::text[]);

-- name: ListPendingRequestsForRepo :many
SELECT r.id, r.application_name, r.environment_id, r.deploy_hold, r.gate_settled_at, r.deployment_id, r.seq, r.project_id
FROM pd_deployment_request r
WHERE (r.repo_name = $1 OR r.repo_id = $1 OR r.repo_id = ANY($2::text[]) OR r.application_name = ANY($3::text[]))
  AND (
    r.gate_settled_at IS NULL
    OR EXISTS (
      SELECT 1 FROM pd_deployment d
      WHERE d.id = r.deployment_id AND d.status IN ('QUEUED', 'STARTING', 'SPEC_UNREADABLE')
    )
  )
ORDER BY r.seq DESC;

-- name: ListRequestProjectsOfApplications :many
-- What the requests of these applications say about the project of a deployment: by its id and, for a
-- redeploy or a rollback, which has no request of its own, by its version.
SELECT DISTINCT application_name, version, deployment_id, project_id
FROM pd_deployment_request
WHERE application_name = ANY($1::text[]);

-- name: ListLatestDecommissions :many
SELECT application_name, environment_id, max(decommissioned_at)::timestamptz AS decommissioned_at
FROM pd_decommission
GROUP BY application_name, environment_id;

-- name: GetLatestDecommissionAt :one
SELECT decommissioned_at
FROM pd_decommission
WHERE application_name = $1 AND environment_id = $2
ORDER BY decommissioned_at DESC
LIMIT 1;
