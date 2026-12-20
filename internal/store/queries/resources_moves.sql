-- Feature 5: Resources and Database Moves.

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
    client_id = $6,
    server = COALESCE(NULLIF(sqlc.arg('server')::text, ''), server)
WHERE id = $1;

-- name: TransferResourceApplication :exec
UPDATE pd_resource
SET application_name = $2
WHERE id = $1;

-- name: SwitchResourceTarget :exec
UPDATE pd_resource
SET server = $2,
    database_name = $3,
    role_name = $3,
    last_provisioned_at = $4
WHERE id = $1;

-- name: DeleteResourceByID :exec
DELETE FROM pd_resource WHERE id = $1;

-- name: InsertDatabaseMove :one
INSERT INTO pd_database_move (
    id, batch_id, application_name, environment_name, resource_name,
    source_server, source_database, target_server, target_database,
    spec_server, spec_database, kept_database, origin, requested_by,
    state, service_name, service_replicas, source_counts, target_counts,
    detail, created_at, started_at, finished_at, drop_after, dropped_at,
    source_bytes, target_free_bytes, volume_free_bytes, deployment_id
)
VALUES (
    $1, $2, $3, $4, $5,
    $6, $7, $8, $9,
    $10, $11, $12, $13, $14,
    $15, $16, $17, $18, $19,
    $20, $21, $22, $23, $24, $25,
    $26, $27, $28, $29
)
RETURNING id, batch_id, application_name, environment_name, resource_name,
          source_server, source_database, target_server, target_database,
          spec_server, spec_database, kept_database, origin, requested_by,
          state, service_name, service_replicas, source_counts, target_counts,
          detail, created_at, started_at, finished_at, drop_after, dropped_at,
          source_bytes, target_free_bytes, volume_free_bytes, deployment_id;

-- name: GetDatabaseMoveByID :one
SELECT id, batch_id, application_name, environment_name, resource_name,
       source_server, source_database, target_server, target_database,
       spec_server, spec_database, kept_database, origin, requested_by,
       state, service_name, service_replicas, source_counts, target_counts,
       detail, created_at, started_at, finished_at, drop_after, dropped_at,
       source_bytes, target_free_bytes, volume_free_bytes, deployment_id
FROM pd_database_move
WHERE id = $1;

-- name: ListDatabaseMoves :many
SELECT id, batch_id, application_name, environment_name, resource_name,
       source_server, source_database, target_server, target_database,
       spec_server, spec_database, kept_database, origin, requested_by,
       state, service_name, service_replicas, source_counts, target_counts,
       detail, created_at, started_at, finished_at, drop_after, dropped_at,
       source_bytes, target_free_bytes, volume_free_bytes, deployment_id
FROM pd_database_move
WHERE ($1::text = '' OR application_name = $1)
ORDER BY created_at DESC, id ASC
LIMIT 200;

-- name: ListDatabaseMovesByBatch :many
SELECT id, batch_id, application_name, environment_name, resource_name,
       source_server, source_database, target_server, target_database,
       spec_server, spec_database, kept_database, origin, requested_by,
       state, service_name, service_replicas, source_counts, target_counts,
       detail, created_at, started_at, finished_at, drop_after, dropped_at,
       source_bytes, target_free_bytes, volume_free_bytes, deployment_id
FROM pd_database_move
WHERE batch_id = $1
ORDER BY id ASC;

-- name: ListDatabaseMovesUnderWay :many
SELECT id, batch_id, application_name, environment_name, resource_name,
       source_server, source_database, target_server, target_database,
       spec_server, spec_database, kept_database, origin, requested_by,
       state, service_name, service_replicas, source_counts, target_counts,
       detail, created_at, started_at, finished_at, drop_after, dropped_at,
       source_bytes, target_free_bytes, volume_free_bytes, deployment_id
FROM pd_database_move
WHERE application_name = $1 AND environment_name = $2
  AND state NOT IN ('MOVED', 'ABORTED', 'REFUSED', 'QUEUED')
ORDER BY created_at ASC;

-- name: ListExpiredKeptDatabaseMoves :many
SELECT id, batch_id, application_name, environment_name, resource_name,
       source_server, source_database, target_server, target_database,
       spec_server, spec_database, kept_database, origin, requested_by,
       state, service_name, service_replicas, source_counts, target_counts,
       detail, created_at, started_at, finished_at, drop_after, dropped_at,
       source_bytes, target_free_bytes, volume_free_bytes, deployment_id
FROM pd_database_move
WHERE state = 'MOVED' AND kept_database IS NOT NULL AND dropped_at IS NULL AND drop_after <= $1
ORDER BY drop_after ASC;

-- name: UpdateDatabaseMoveState :exec
UPDATE pd_database_move
SET state = $2,
    detail = COALESCE($3, detail),
    started_at = COALESCE($4, started_at),
    finished_at = COALESCE($5, finished_at),
    kept_database = COALESCE($6, kept_database),
    drop_after = COALESCE($7, drop_after),
    dropped_at = COALESCE($8, dropped_at),
    deployment_id = COALESCE($9, deployment_id)
WHERE id = $1;

-- name: UpdateDatabaseMoveCounts :exec
UPDATE pd_database_move
SET source_counts = $2,
    target_counts = $3
WHERE id = $1;

-- name: ConfirmDatabaseMovesForDeployment :exec
UPDATE pd_database_move
SET state = 'MOVED',
    finished_at = $2,
    drop_after = CASE WHEN kept_database IS NOT NULL THEN $3 ELSE NULL END
WHERE deployment_id = $1 AND state = 'SWITCHED';
