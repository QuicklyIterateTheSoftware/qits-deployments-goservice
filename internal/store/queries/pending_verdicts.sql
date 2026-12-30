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

-- name: OldestStuckPendingVerdict :one
SELECT v.occurred_at
FROM pd_pending_verdict v
WHERE v.event_name IS NOT NULL
   OR NOT EXISTS (
       SELECT 1
       FROM pd_deployment cur
       JOIN pd_deployment newer
         ON newer.application_name = cur.application_name
        AND newer.environment_id IS NOT DISTINCT FROM cur.environment_id
       WHERE cur.id = v.deployment_id
         AND cur.status = 'ACTIVE'
         AND newer.status = 'STARTING'
         AND newer.seq > cur.seq
   )
ORDER BY v.occurred_at ASC
LIMIT 1;
