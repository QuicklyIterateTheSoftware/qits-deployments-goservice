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
-- The newest name and project of each of these repositories, by the ids that releases gave them; an
-- id that none gave is left out. A rename reaches both tables (ReplaceRepositoryName). Each value is a
-- step or two in an index (V0010, V0011), however long the history is.
SELECT k.id::text AS id,
       COALESCE(
           (SELECT o.repo_name FROM pd_owed_release o WHERE o.repo_id = k.id AND o.repo_name <> '' ORDER BY o.seq DESC LIMIT 1),
           (SELECT r.repo_name FROM pd_deployment_request r WHERE r.repo_id = k.id AND r.repo_name <> '' ORDER BY r.seq DESC LIMIT 1),
           '')::text AS name,
       COALESCE(
           (SELECT o.project_id FROM pd_owed_release o WHERE o.repo_id = k.id AND o.project_id <> '' ORDER BY o.seq DESC LIMIT 1),
           (SELECT r.project_id FROM pd_deployment_request r WHERE r.repo_id = k.id AND r.project_id <> '' ORDER BY r.seq DESC LIMIT 1),
           '')::text AS project
FROM unnest(@ids::text[]) AS k(id)
-- No EXISTS: for that the planner reads the whole table when it expects to find the id soon.
WHERE COALESCE(
    (SELECT o.seq FROM pd_owed_release o WHERE o.repo_id = k.id ORDER BY o.seq DESC LIMIT 1),
    (SELECT r.seq FROM pd_deployment_request r WHERE r.repo_id = k.id ORDER BY r.seq DESC LIMIT 1)) IS NOT NULL;

-- name: IsProjectOfReleases :one
-- Whether a release ever named this project. It reads both tables whole: only for a project that no
-- event told of.
SELECT (EXISTS (SELECT 1 FROM pd_deployment_request r WHERE r.project_id = @project::text)
     OR EXISTS (SELECT 1 FROM pd_owed_release o WHERE o.project_id = @project::text))::bool AS known;

-- name: ListApplicationRepositories :many
-- The repository that each of these applications was last deployed from, each in the environment at
-- the same place in the other list, which is empty for one on no environment. A refused or failed
-- request is left out, as in ListApplicationProjects: its repository may be a stranger's.
SELECT p.application_name::text AS application_name, p.environment_id::text AS environment_id,
       l.repo_id, l.repo_name, l.project_id
FROM (SELECT unnest(@application_names::text[]) AS application_name, unnest(@environment_ids::text[]) AS environment_id) p
CROSS JOIN LATERAL (
    SELECT r.repo_id, r.repo_name, r.project_id
    FROM pd_deployment_request r
    JOIN pd_deployment d ON d.id = r.deployment_id
    WHERE r.application_name = p.application_name
      AND (r.environment_id = p.environment_id OR (p.environment_id = '' AND r.environment_id IS NULL))
      AND (r.repo_id <> '' OR r.repo_name <> '')
      AND d.status IN ('ACTIVE', 'SUPERSEDED', 'SCALED_TO_ZERO', 'DECOMMISSIONED', 'GONE')
    ORDER BY r.seq DESC
    LIMIT 1
) l;

-- name: ListApplicationRollbackFloors :many
-- The served versions of each application in its environment since its latest decommission,
-- picking the newest row per version so Go can select the highest version numerically with
-- domain.CompareVersions.
SELECT p.application_name::text AS application_name, p.environment_id::text AS environment_id,
       l.version, l.seq, l.rollback_floor, l.rollback_floor_reason
FROM (SELECT unnest(@application_names::text[]) AS application_name, unnest(@environment_ids::text[]) AS environment_id) p
CROSS JOIN LATERAL (
    SELECT DISTINCT ON (d.version)
           d.version, d.seq, d.rollback_floor, d.rollback_floor_reason
    FROM pd_deployment d
    WHERE d.application_name = p.application_name
      AND (d.environment_id = p.environment_id OR (p.environment_id = '' AND d.environment_id IS NULL))
      AND COALESCE(d.version, '') <> ''
      AND (
          d.status IN ('ACTIVE', 'SCALED_TO_ZERO', 'GONE')
          OR (d.status = 'DECOMMISSIONED' AND btrim(COALESCE(d.container_name, '')) <> '')
      )
      AND d.created_at > COALESCE(
          (SELECT max(dc.decommissioned_at)
           FROM pd_decommission dc
           WHERE dc.application_name = p.application_name
             AND (dc.environment_id = p.environment_id OR (p.environment_id = '' AND dc.environment_id IS NULL))),
          '-infinity'::timestamptz
      )
    ORDER BY d.version, d.seq DESC
) l;

-- name: GetPublicIngressNode :one
SELECT COALESCE((SELECT node FROM pd_public_ingress_node), '')::text AS node;

-- name: SetPublicIngressNode :exec
INSERT INTO pd_public_ingress_node (node) VALUES ($1) ON CONFLICT (one) DO UPDATE SET node = excluded.node;
