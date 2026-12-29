-- name: RecordPendingVerdict :exec
INSERT INTO pd_pending_verdict (id, deployment_id, event_name, payload, causation_id, occurred_at, cleanup)
VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (id) DO NOTHING;

-- name: ListPendingVerdicts :many
SELECT * FROM pd_pending_verdict ORDER BY seq;

-- name: VerdictAnnounced :exec
UPDATE pd_pending_verdict SET event_name = NULL WHERE id = $1;

-- name: DeletePendingVerdict :exec
DELETE FROM pd_pending_verdict WHERE id = $1;
