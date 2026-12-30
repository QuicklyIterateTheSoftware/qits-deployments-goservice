-- name: InsertMove :exec
INSERT INTO pd_move (id, application_name, environment_id, environment_name, service, node, from_node, from_swarm, from_id,
                     from_address, to_node, to_swarm, to_id, own_swarm, word_start, word_name, word_back, step, step_since,
                     created_at, created_by, kind, from_kind, to_kind, from_public_node, to_public_node)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26);

-- name: OpenMove :one
SELECT * FROM pd_move WHERE result IS NULL;

-- name: GetMove :one
SELECT * FROM pd_move WHERE id = $1;

-- name: ListMoves :many
SELECT * FROM pd_move ORDER BY created_at DESC, id DESC LIMIT $1;

-- name: UpdateMove :execrows
-- Not one that is over: its result stays.
UPDATE pd_move SET step = $2, step_since = $3, deadline = $4, silent_since = $5, told = $6, result = $7, reason = $8, to_address = $9
WHERE id = $1 AND result IS NULL;
