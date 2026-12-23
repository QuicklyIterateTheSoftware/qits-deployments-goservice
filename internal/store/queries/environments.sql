-- name: ListEnvironments :many
SELECT id, name, network, designated, created_at, causation_id
FROM pd_environment
ORDER BY created_at DESC, id DESC;

-- name: GetEnvironmentByID :one
SELECT id, name, network, designated, created_at, causation_id
FROM pd_environment
WHERE id = $1;

-- name: GetEnvironmentByName :one
SELECT id, name, network, designated, created_at, causation_id
FROM pd_environment
WHERE name = $1;

-- name: ListEnvironmentsOfApplication :many
-- Every environment that has or had an application of this name: it is in the catalogue, was
-- deployed, or was decommissioned. So a retired application is found too.
SELECT e.id, e.name
FROM pd_environment e
WHERE EXISTS (SELECT 1 FROM pd_deployment d WHERE d.application_name = $1 AND d.environment_id = e.id)
   OR EXISTS (SELECT 1 FROM pd_decommission x WHERE x.application_name = $1 AND x.environment_id = e.id)
   OR EXISTS (SELECT 1 FROM pd_service s JOIN pd_service_link l ON l.service_id = s.id
              WHERE s.name = $1 AND l.environment_id = e.id)
ORDER BY e.name ASC;

-- name: GetDesignatedEnvironment :one
SELECT id, name, network, designated, created_at, causation_id
FROM pd_environment
WHERE designated = true
ORDER BY created_at ASC, id ASC
LIMIT 1;

-- name: InsertEnvironment :one
INSERT INTO pd_environment (id, name, network, designated, created_at, causation_id)
VALUES ($1, $2, $3, $4, $5, $6)
RETURNING id, name, network, designated, created_at, causation_id;

-- name: UpdateEnvironment :one
UPDATE pd_environment
SET name = $2, designated = $3
WHERE id = $1
RETURNING id, name, network, designated, created_at, causation_id;

-- name: ClearDesignatedEnvironments :exec
UPDATE pd_environment
SET designated = false
WHERE designated = true AND id <> $1;

-- name: DeleteEnvironment :exec
DELETE FROM pd_environment
WHERE id = $1;

-- name: ListServices :many
SELECT id, name, branch, available_on_env, health_path, created_at, causation_id
FROM pd_service
ORDER BY created_at ASC, id ASC;

-- name: GetServiceByName :one
SELECT id, name, branch, available_on_env, health_path, created_at, causation_id
FROM pd_service
WHERE name = $1;

-- name: InsertService :one
INSERT INTO pd_service (id, name, branch, available_on_env, health_path, created_at, causation_id)
VALUES ($1, $2, $3, $4, $5, $6, $7)
RETURNING id, name, branch, available_on_env, health_path, created_at, causation_id;

-- name: UpdateService :one
UPDATE pd_service
SET branch = $2, available_on_env = $3, health_path = $4
WHERE id = $1
RETURNING id, name, branch, available_on_env, health_path, created_at, causation_id;

-- name: DeleteServiceByID :exec
DELETE FROM pd_service
WHERE id = $1;

-- name: ListServiceLinksByEnvironment :many
SELECT l.id, l.service_id, l.environment_id, l.created_at,
       s.name AS service_name, s.branch AS service_branch,
       s.available_on_env AS service_available_on_env, s.health_path AS service_health_path,
       s.created_at AS service_created_at
FROM pd_service_link l
JOIN pd_service s ON s.id = l.service_id
WHERE l.environment_id = $1
ORDER BY l.created_at ASC, l.id ASC;

-- name: ListServiceLinksByService :many
SELECT id, service_id, environment_id, created_at
FROM pd_service_link
WHERE service_id = $1
ORDER BY created_at ASC, id ASC;

-- name: ListAllServiceLinks :many
SELECT id, service_id, environment_id, created_at
FROM pd_service_link
ORDER BY created_at ASC, id ASC;

-- name: InsertServiceLink :exec
INSERT INTO pd_service_link (id, service_id, environment_id, created_at)
VALUES ($1, $2, $3, $4)
ON CONFLICT (service_id, environment_id) DO NOTHING;

-- name: DeleteServiceLinksByService :exec
DELETE FROM pd_service_link
WHERE service_id = $1;

-- name: DeleteServiceLinksByEnvironment :exec
DELETE FROM pd_service_link
WHERE environment_id = $1;

-- name: DeleteDeploymentsByEnvironment :exec
WITH deleted AS (DELETE FROM pd_deployment WHERE environment_id = $1 RETURNING id)
DELETE FROM pd_deployment_access WHERE deployment_id IN (SELECT id FROM deleted);
