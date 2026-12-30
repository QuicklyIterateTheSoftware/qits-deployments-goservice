-- name: PutRenameSwap :exec
-- A new one, or one that another deployment takes over: then no failure is recorded any more.
INSERT INTO pd_rename_swap (environment_id, predecessor, deployment_id, predecessor_deployment, predecessor_service, predecessor_swarm,
                            predecessor_nodes_id, successor, successor_service, successor_was_there, opened_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
ON CONFLICT (environment_id, predecessor) DO UPDATE
    SET deployment_id = excluded.deployment_id, predecessor_deployment = excluded.predecessor_deployment,
        predecessor_service = excluded.predecessor_service, predecessor_swarm = excluded.predecessor_swarm,
        predecessor_nodes_id = excluded.predecessor_nodes_id, successor = excluded.successor,
        successor_service = excluded.successor_service, successor_was_there = excluded.successor_was_there, opened_at = excluded.opened_at,
        failed_status = NULL, failed_detail = '', failed_event = '', failed_interrupted = false;

-- name: GetRenameSwap :one
SELECT * FROM pd_rename_swap WHERE environment_id = $1 AND predecessor = $2;

-- name: GetRenameSwapOfDeployment :one
SELECT * FROM pd_rename_swap WHERE deployment_id = $1;

-- name: ListRenameSwaps :many
SELECT * FROM pd_rename_swap ORDER BY opened_at, environment_id, predecessor;

-- name: FailRenameSwap :exec
-- The first reason counts.
UPDATE pd_rename_swap SET failed_status = $2, failed_detail = $3, failed_event = $4, failed_interrupted = $5
WHERE deployment_id = $1 AND failed_status IS NULL;

-- name: DropRenameSwap :exec
DELETE FROM pd_rename_swap WHERE deployment_id = $1;
