-- name: UpsertProject :execrows
INSERT INTO pd_project (slug, project_id, present, supports_environments, event_id, occurred_at)
VALUES ($1, $2, $3, $4, $5, $6)
ON CONFLICT (slug) DO UPDATE
    SET project_id            = excluded.project_id,
        present               = excluded.present,
        supports_environments = excluded.supports_environments,
        event_id              = excluded.event_id,
        occurred_at           = excluded.occurred_at
    WHERE (excluded.occurred_at, excluded.event_id) > (pd_project.occurred_at, pd_project.event_id);

-- name: FindProject :one
-- The project named by its id or its slug; a present one wins over a deleted one.
SELECT slug, project_id, present, supports_environments, event_id, occurred_at
FROM pd_project
WHERE project_id = sqlc.arg(named)::text OR slug = lower(sqlc.arg(named)::text)
ORDER BY present DESC, occurred_at DESC
LIMIT 1;

-- name: ListApplicationProjects :many
-- The project of each application in each environment, by id or slug as it was stored: the one its
-- newest accepted request names, a refused or failed one left out.
SELECT DISTINCT ON (r.application_name, r.environment_id)
       r.application_name, r.environment_id, r.project_id, r.repo_id, r.repo_name
FROM pd_deployment_request r
JOIN pd_deployment d ON d.id = r.deployment_id
WHERE r.project_id IS NOT NULL
  AND d.status IN ('ACTIVE', 'SUPERSEDED', 'SCALED_TO_ZERO', 'DECOMMISSIONED', 'GONE')
ORDER BY r.application_name, r.environment_id, r.seq DESC;

-- name: ReleasedBy :one
-- The repository and the project that the request of a deployment names.
SELECT project_id, repo_id, repo_name
FROM pd_deployment_request
WHERE deployment_id = $1
ORDER BY seq DESC
LIMIT 1;

-- name: ProjectOfApplication :one
-- One row of ListApplicationProjects.
SELECT r.project_id
FROM pd_deployment_request r
JOIN pd_deployment d ON d.id = r.deployment_id
WHERE r.application_name = $1
  AND r.environment_id = $2
  AND r.project_id IS NOT NULL
  AND d.status IN ('ACTIVE', 'SUPERSEDED', 'SCALED_TO_ZERO', 'DECOMMISSIONED', 'GONE')
ORDER BY r.seq DESC
LIMIT 1;

-- name: ListProjects :many
-- Every project, the deleted ones and the older ones first.
SELECT slug, project_id
FROM pd_project
ORDER BY present ASC, occurred_at ASC;
