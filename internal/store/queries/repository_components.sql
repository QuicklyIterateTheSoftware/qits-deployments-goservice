-- name: UpsertRepositoryComponent :exec
INSERT INTO pd_repository_component (repo_id, project_slug, repo_name, component, updated_at)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (repo_id) DO UPDATE SET
    project_slug = EXCLUDED.project_slug,
    repo_name    = EXCLUDED.repo_name,
    component    = EXCLUDED.component,
    updated_at   = EXCLUDED.updated_at;

-- name: GetRepositoryComponentByID :one
SELECT component FROM pd_repository_component WHERE repo_id = $1;

-- name: GetRepositoryComponentByName :one
SELECT component FROM pd_repository_component
WHERE project_slug = $1 AND repo_name = $2
ORDER BY updated_at DESC
LIMIT 1;
