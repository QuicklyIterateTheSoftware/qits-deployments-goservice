-- name: ListServiceHomes :many
SELECT * FROM pd_service_home ORDER BY service;

-- name: SetServiceHome :exec
INSERT INTO pd_service_home (service, application, home, nodes_id, problem, changed_at, changed_by, moving_since, takeover_key, swarm)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
ON CONFLICT (service) DO UPDATE
    SET application = excluded.application, home = excluded.home, nodes_id = excluded.nodes_id,
        problem = excluded.problem, changed_at = excluded.changed_at, changed_by = excluded.changed_by,
        moving_since = excluded.moving_since, takeover_key = excluded.takeover_key,
        swarm = excluded.swarm;

-- name: DeleteServiceHome :exec
DELETE FROM pd_service_home WHERE service = $1;
