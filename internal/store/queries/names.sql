-- name: RecordDeploymentAccess :exec
INSERT INTO pd_deployment_access (deployment_id, exposure, public_name, replaces)
VALUES ($1, $2, $3, $4)
ON CONFLICT (deployment_id) DO UPDATE
    SET exposure = excluded.exposure, public_name = excluded.public_name, replaces = excluded.replaces;

-- name: ListNamedDeployments :many
-- The deployment each place's name comes from: the one its last DeploymentActive announced. That is
-- the ACTIVE one, else the newest that ever was, stopped or gone included, unless it was retired. A
-- deployment that is queued, failed, rolled back or superseded never changed the name.
WITH announced AS (
    SELECT DISTINCT ON (application_name, environment_id)
           id, application_name, environment_id, status, container_name, browser_host, routes, seq
    FROM pd_deployment
    WHERE status IN ('ACTIVE', 'SCALED_TO_ZERO', 'GONE', 'DECOMMISSIONED')
    ORDER BY application_name, environment_id, (status = 'ACTIVE') DESC, seq DESC
)
SELECT d.id, d.application_name, d.environment_id, d.container_name, d.browser_host, d.routes, d.seq,
       e.name AS environment_name, e.designated,
       a.exposure, a.public_name, a.replaces,
       (SELECT r.project_id
        FROM pd_deployment_request r
        JOIN pd_deployment rd ON rd.id = r.deployment_id
        WHERE r.application_name = d.application_name
          AND r.environment_id = d.environment_id
          AND r.project_id IS NOT NULL
          AND rd.status IN ('ACTIVE', 'SUPERSEDED', 'SCALED_TO_ZERO', 'DECOMMISSIONED', 'GONE')
        ORDER BY r.seq DESC
        LIMIT 1) AS project_id
FROM announced d
JOIN pd_environment e ON e.id = d.environment_id
LEFT JOIN pd_deployment_access a ON a.deployment_id = d.id
WHERE d.status <> 'DECOMMISSIONED'
ORDER BY e.name, d.application_name;

-- name: ListKnownRepositories :many
-- Every repository that a release named by an id, with its newest name and project. A rename reaches
-- the owed releases only (RenameOwedReleaseRepository), so their name wins over the requests'.
SELECT k.repo_id::text AS id,
       COALESCE((array_agg(k.repo_name ORDER BY k.source, k.seq DESC) FILTER (WHERE k.repo_name <> ''))[1], '')::text AS name,
       COALESCE((array_agg(k.project_id ORDER BY k.source, k.seq DESC) FILTER (WHERE k.project_id <> ''))[1], '')::text AS project
FROM (
    SELECT repo_id, repo_name, project_id, seq, 0 AS source FROM pd_owed_release
    UNION ALL
    SELECT repo_id, repo_name, project_id, seq, 1 AS source FROM pd_deployment_request
) k
WHERE k.repo_id <> ''
GROUP BY k.repo_id;

-- name: ListApplicationRepositories :many
-- The repository that each application was last deployed from in each environment. A refused or failed
-- request is left out, as in ListApplicationProjects: its repository may be a stranger's.
SELECT DISTINCT ON (r.application_name, r.environment_id)
       r.application_name, r.environment_id, r.repo_id, r.repo_name, r.project_id
FROM pd_deployment_request r
JOIN pd_deployment d ON d.id = r.deployment_id
WHERE (r.repo_id <> '' OR r.repo_name <> '')
  AND d.status IN ('ACTIVE', 'SUPERSEDED', 'SCALED_TO_ZERO', 'DECOMMISSIONED', 'GONE')
ORDER BY r.application_name, r.environment_id, r.seq DESC;
