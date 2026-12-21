-- Resource claims.

-- name: GetResourceOne :one
SELECT id, application_name, environment_name, resource_name, resource_type,
       database_name, role_name, password, created_at, last_provisioned_at, client_id, server
FROM pd_resource
WHERE application_name = $1
  AND environment_name IS NOT DISTINCT FROM sqlc.narg('environment_name')::varchar
  AND resource_name = $2;

-- name: ListResourcesByDatabase :many
SELECT id, application_name, environment_name, resource_name, resource_type,
       database_name, role_name, password, created_at, last_provisioned_at, client_id, server
FROM pd_resource
WHERE database_name = $1;

-- name: ListResourcesByRole :many
SELECT id, application_name, environment_name, resource_name, resource_type,
       database_name, role_name, password, created_at, last_provisioned_at, client_id, server
FROM pd_resource
WHERE role_name = $1;

-- name: ListResourcesByClientID :many
SELECT id, application_name, environment_name, resource_name, resource_type,
       database_name, role_name, password, created_at, last_provisioned_at, client_id, server
FROM pd_resource
WHERE client_id = $1;

-- name: InsertResource :one
INSERT INTO pd_resource (
    id, application_name, environment_name, resource_name, resource_type,
    database_name, role_name, password, created_at, last_provisioned_at, client_id, server
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
RETURNING id, application_name, environment_name, resource_name, resource_type,
          database_name, role_name, password, created_at, last_provisioned_at, client_id, server;

-- name: UpdateResourceProvisioned :exec
UPDATE pd_resource
SET resource_type = $2,
    database_name = $3,
    role_name = $4,
    password = $5,
    client_id = $6,
    last_provisioned_at = $7
WHERE id = $1;

-- name: UpdateResourceBoot :exec
UPDATE pd_resource
SET resource_type = $2,
    database_name = $3,
    role_name = $4,
    password = $5,
    client_id = $6
WHERE id = $1;

-- name: TransferResourceApplication :exec
UPDATE pd_resource
SET application_name = $2
WHERE id = $1;

-- name: DeleteResourceByID :exec
DELETE FROM pd_resource WHERE id = $1;
