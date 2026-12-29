-- name: ListNodesWaits :many
SELECT * FROM pd_nodes_wait ORDER BY since, id;

-- name: BeginNodesWait :exec
INSERT INTO pd_nodes_wait (id, kind, service, application, since)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (id) DO NOTHING;

-- name: NodesWaitTold :exec
UPDATE pd_nodes_wait SET told_at = $2 WHERE id = $1;

-- name: NodesWaitFiling :exec
UPDATE pd_nodes_wait SET filing_at = $2 WHERE id = $1;

-- name: NodesWaitFiled :exec
UPDATE pd_nodes_wait SET issue = $2 WHERE id = $1;

-- name: EndNodesWait :exec
DELETE FROM pd_nodes_wait WHERE id = $1;
