-- What held deployments wait for (qits-5209). A criterion counts while its state is WAITING and its
-- request is still held; every write after the first names the revision it was decided on. A project slug
-- that is known already is kept when a later look does not learn it.

-- name: SetAutoResolve :exec
INSERT INTO pd_auto_resolve (request_id, revision, release_request, follows, toggle, toggle_value, state, set_by, set_at, release_request_project_slug)
VALUES ($1, $2, $3, $4, $5, $6, 'WAITING', $7, $8, $9)
ON CONFLICT (request_id) DO UPDATE
SET revision = EXCLUDED.revision, release_request = EXCLUDED.release_request, follows = EXCLUDED.follows,
    toggle = EXCLUDED.toggle, toggle_value = EXCLUDED.toggle_value, state = EXCLUDED.state, detail = NULL,
    set_by = EXCLUDED.set_by, set_at = EXCLUDED.set_at, ended_at = NULL, issue = NULL,
    release_request_project_slug = EXCLUDED.release_request_project_slug;

-- name: DeleteAutoResolve :exec
DELETE FROM pd_auto_resolve WHERE request_id = $1;

-- name: ListAutoResolves :many
SELECT * FROM pd_auto_resolve WHERE request_id = ANY(@request_ids::text[]);

-- name: GetWaitingAutoResolve :one
SELECT sqlc.embed(a), sqlc.embed(r)
FROM pd_auto_resolve a
JOIN pd_deployment_request r ON r.id = a.request_id
WHERE a.request_id = $1 AND a.state = 'WAITING'
  AND r.deploy_hold AND r.gate_settled_at IS NULL AND r.quality_gate <> 'MET';

-- name: ListWaitingAutoResolves :many
-- The requests whose criterion waits: all, or those that wait for this release request or toggle.
SELECT a.request_id
FROM pd_auto_resolve a
JOIN pd_deployment_request r ON r.id = a.request_id
WHERE a.state = 'WAITING'
  AND r.deploy_hold AND r.gate_settled_at IS NULL AND r.quality_gate <> 'MET'
  AND (sqlc.narg(release_request)::text IS NULL OR a.release_request = sqlc.narg(release_request) OR a.follows = sqlc.narg(release_request))
  AND (sqlc.narg(toggle)::text IS NULL OR a.toggle = sqlc.narg(toggle))
ORDER BY r.seq;

-- name: MeetAutoResolve :execrows
UPDATE pd_auto_resolve
SET state = 'MET', follows = $3, detail = NULL, ended_at = $4,
    release_request_project_slug = COALESCE($5, release_request_project_slug)
WHERE request_id = $1 AND revision = $2 AND state = 'WAITING';

-- name: EndAutoResolve :execrows
-- It can no longer be met.
UPDATE pd_auto_resolve
SET state = 'IMPOSSIBLE', follows = $3, detail = $4, ended_at = $5,
    release_request_project_slug = COALESCE($6, release_request_project_slug)
WHERE request_id = $1 AND revision = $2 AND state = 'WAITING';

-- name: NoteAutoResolve :exec
-- It goes on waiting: what it follows now, and why the last look at it failed.
UPDATE pd_auto_resolve
SET follows = $3, detail = $4, release_request_project_slug = COALESCE($5, release_request_project_slug)
WHERE request_id = $1 AND revision = $2 AND state = 'WAITING';

-- name: ExplainAutoResolve :exec
-- It goes on waiting, and the last look at it failed.
UPDATE pd_auto_resolve
SET detail = $3, release_request_project_slug = COALESCE($4, release_request_project_slug)
WHERE request_id = $1 AND revision = $2 AND state = 'WAITING';

-- name: ListHeldReleaseRequests :many
-- The held requests that belong to a release request, each with the one its criterion waits for.
SELECT r.id, r.application_name, r.version, r.repo_id, r.repo_name, r.project_id,
       r.release_request_qualified_id::text AS release_request,
       COALESCE(a.follows, a.release_request, '')::text AS waits_for
FROM pd_deployment_request r
LEFT JOIN pd_auto_resolve a ON a.request_id = r.id AND a.state = 'WAITING'
WHERE r.deploy_hold AND r.gate_settled_at IS NULL AND r.quality_gate <> 'MET'
  AND COALESCE(r.release_request_qualified_id, '') <> ''
ORDER BY r.seq;

-- name: ListToggleWaits :many
-- The held requests that wait for a toggle.
SELECT a.toggle::text AS slug, a.toggle_value::boolean AS value, r.application_name, r.version, e.name AS environment_name
FROM pd_auto_resolve a
JOIN pd_deployment_request r ON r.id = a.request_id
LEFT JOIN pd_environment e ON e.id = r.environment_id
WHERE a.state = 'WAITING' AND a.toggle IS NOT NULL
  AND r.deploy_hold AND r.gate_settled_at IS NULL AND r.quality_gate <> 'MET'
ORDER BY a.toggle, r.seq;

-- name: ForgetHoldIssue :exec
-- The issue was resolved although the request is still held, because nobody had to act or the cause is
-- another one now. Without it the request counts as one that has no issue yet.
UPDATE pd_deployment_request
SET hold_issue = NULL
WHERE id = $1 AND hold_issue = $2 AND hold_issue_resolved_at IS NULL;

-- name: SetAutoResolveIssue :exec
-- The issue that names the cause of an IMPOSSIBLE criterion.
UPDATE pd_auto_resolve
SET issue = $3
WHERE request_id = $1 AND revision = $2 AND state = 'IMPOSSIBLE';
