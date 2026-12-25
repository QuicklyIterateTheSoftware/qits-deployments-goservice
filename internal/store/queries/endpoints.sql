-- qits-5002: declared public endpoints.

-- name: UpsertEndpointDeclaration :exec
INSERT INTO pd_endpoint_declaration (application_name, version, endpoints, refused, unread, read_at)
VALUES ($1, $2, $3, $4, $5, $6)
ON CONFLICT (application_name, version) DO UPDATE
    SET endpoints = excluded.endpoints, refused = excluded.refused, unread = excluded.unread, read_at = excluded.read_at;

-- name: GetEndpointDeclaration :one
SELECT application_name, version, endpoints, refused, unread, read_at
FROM pd_endpoint_declaration
WHERE application_name = $1 AND version = $2;

-- name: ListRefusedEndpointDeclarations :many
-- The file each application's last deployed or attempted release has, where it is refused. An
-- application retired since has none.
SELECT l.application_name, l.version, l.refused::text AS refused, l.unread, l.read_at
FROM (SELECT DISTINCT ON (application_name) application_name, version, refused, unread, read_at
      FROM pd_endpoint_declaration
      ORDER BY application_name, read_at DESC) l
WHERE l.refused IS NOT NULL
  AND NOT EXISTS (
      SELECT 1
      FROM (SELECT status, finished_at FROM pd_deployment n
            WHERE n.application_name = l.application_name ORDER BY seq DESC LIMIT 1) newest
      WHERE newest.status = 'DECOMMISSIONED' AND newest.finished_at > l.read_at)
ORDER BY l.application_name;

-- name: ListEndpointPlaces :many
-- What is deployed where, with what its release declares. As for the names (ListNamedDeployments), a
-- stopped or gone deployment still counts, and a retired or renamed application does not.
WITH announced AS (
    SELECT DISTINCT ON (application_name, environment_id)
           id, application_name, environment_id, status, version, seq
    FROM pd_deployment
    WHERE status IN ('ACTIVE', 'SCALED_TO_ZERO', 'GONE', 'DECOMMISSIONED')
    ORDER BY application_name, environment_id, (status = 'ACTIVE') DESC, seq DESC
), live AS (
    SELECT n.id, n.application_name, n.environment_id, n.version, n.seq, a.replaces
    FROM announced n
    LEFT JOIN pd_deployment_access a ON a.deployment_id = n.id
    WHERE n.status <> 'DECOMMISSIONED'
)
SELECT l.application_name, e.id AS environment_id, e.name AS environment_name, l.version, l.replaces,
       d.endpoints, d.refused, d.unread,
       (SELECT r.project_id
        FROM pd_deployment_request r
        JOIN pd_deployment rd ON rd.id = r.deployment_id
        WHERE r.application_name = l.application_name
          AND r.environment_id = l.environment_id
          AND r.project_id IS NOT NULL
          AND rd.status IN ('ACTIVE', 'SUPERSEDED', 'SCALED_TO_ZERO', 'DECOMMISSIONED', 'GONE')
        ORDER BY r.seq DESC
        LIMIT 1) AS project_id
FROM live l
JOIN pd_environment e ON e.id = l.environment_id
LEFT JOIN pd_endpoint_declaration d ON d.application_name = l.application_name AND d.version = l.version
WHERE NOT EXISTS (
    SELECT 1 FROM live s
    WHERE s.environment_id = l.environment_id AND s.replaces = l.application_name AND s.seq > l.seq)
ORDER BY e.id, l.application_name;

-- name: LockEndpoints :exec
-- Whoever decides which application has an endpoint does so alone.
SELECT pg_advisory_xact_lock(hashtext('pd_endpoint'));

-- name: ListEndpoints :many
-- retired: its application was retired after it was declared. The answer is that to the path or port,
-- whatever its cookies are, and a refusal comes first.
SELECT p.id, p.environment_id, e.name AS environment_name, p.project_slug, p.application_name, p.kind,
       p.target, p.cookies, p.container_port, p.deployed, p.refused, p.declared_at, p.access, p.issuer,
       d.approved, d.decided_by, d.decided_at,
       EXISTS (
           SELECT 1
           FROM (SELECT status, finished_at FROM pd_deployment n
                 WHERE n.application_name = p.application_name AND n.environment_id = p.environment_id
                 ORDER BY seq DESC LIMIT 1) newest
           WHERE newest.status = 'DECOMMISSIONED' AND newest.finished_at > p.declared_at) AS retired
FROM pd_endpoint p
JOIN pd_environment e ON e.id = p.environment_id
LEFT JOIN pd_endpoint_decision d ON d.endpoint_id = (
    SELECT x.endpoint_id
    FROM pd_endpoint o
    JOIN pd_endpoint_decision x ON x.endpoint_id = o.id
    WHERE (o.environment_id, o.project_slug, o.application_name, o.kind, o.target)
        = (p.environment_id, p.project_slug, p.application_name, p.kind, p.target)
    ORDER BY x.approved, x.decided_at DESC, o.id
    LIMIT 1)
ORDER BY e.name, p.project_slug, p.application_name, p.kind, p.target, p.cookies, p.id;

-- name: UpsertEndpoint :exec
INSERT INTO pd_endpoint (id, environment_id, project_slug, application_name, kind, target, cookies, deployed, refused, declared_at, container_port, access, issuer)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
ON CONFLICT (id) DO UPDATE
    SET deployed = excluded.deployed, refused = excluded.refused, container_port = excluded.container_port,
        access = excluded.access, issuer = excluded.issuer;

-- name: DeleteEndpoints :exec
DELETE FROM pd_endpoint WHERE id = ANY(sqlc.arg(ids)::text[]);

-- name: DecideEndpoint :exec
-- The answer is for the path or port: every row of it gets the same one.
INSERT INTO pd_endpoint_decision (endpoint_id, approved, decided_by, decided_at)
SELECT o.id, sqlc.arg(approved)::boolean, sqlc.arg(decided_by)::text, sqlc.arg(decided_at)::timestamptz
FROM pd_endpoint p
JOIN pd_endpoint o ON (o.environment_id, o.project_slug, o.application_name, o.kind, o.target)
                    = (p.environment_id, p.project_slug, p.application_name, p.kind, p.target)
WHERE p.id = sqlc.arg(endpoint_id)
ON CONFLICT (endpoint_id) DO UPDATE
    SET approved = excluded.approved, decided_by = excluded.decided_by, decided_at = excluded.decided_at;

-- name: CarryRefusals :exec
-- What a person refused the predecessor of a rename is refused its successor, unless a person has
-- answered that one.
WITH carried AS (
    INSERT INTO pd_endpoint (id, environment_id, project_slug, application_name, kind, target, cookies, deployed, refused, declared_at, container_port, access, issuer)
    SELECT gen_random_uuid()::text, p.environment_id, p.project_slug, sqlc.arg(successor)::varchar, p.kind, p.target, p.cookies, false, p.refused, p.declared_at, p.container_port, p.access, p.issuer
    FROM pd_endpoint p
    JOIN pd_endpoint_decision d ON d.endpoint_id = p.id AND NOT d.approved
    WHERE p.environment_id = sqlc.arg(environment_id) AND p.application_name = sqlc.arg(predecessor)
      AND NOT EXISTS (
          SELECT 1 FROM pd_endpoint o JOIN pd_endpoint_decision x ON x.endpoint_id = o.id
          WHERE (o.environment_id, o.project_slug, o.application_name, o.kind, o.target)
              = (p.environment_id, p.project_slug, sqlc.arg(successor)::varchar, p.kind, p.target))
    ON CONFLICT ON CONSTRAINT uq_pd_endpoint DO UPDATE SET refused = excluded.refused
    RETURNING id, kind, target, cookies
)
INSERT INTO pd_endpoint_decision (endpoint_id, approved, decided_by, decided_at)
SELECT c.id, false, d.decided_by, d.decided_at
FROM carried c
JOIN pd_endpoint p ON p.environment_id = sqlc.arg(environment_id) AND p.application_name = sqlc.arg(predecessor)
                  AND (p.kind, p.target, p.cookies) = (c.kind, c.target, c.cookies)
JOIN pd_endpoint_decision d ON d.endpoint_id = p.id AND NOT d.approved
ON CONFLICT (endpoint_id) DO NOTHING;

-- name: ListRepositoriesDeployedAs :many
-- The repositories whose releases have run as an application, the last one first.
SELECT r.repo_id, r.project_id, r.repo_name
FROM pd_deployment d
JOIN pd_deployment_request r ON r.deployment_id = d.id
WHERE d.application_name = sqlc.arg(application_name) AND d.environment_id = sqlc.arg(environment_id)
  AND d.id <> sqlc.arg(but)
  AND d.status IN ('ACTIVE', 'SCALED_TO_ZERO', 'GONE', 'DECOMMISSIONED', 'SUPERSEDED')
GROUP BY r.repo_id, r.project_id, r.repo_name
ORDER BY max(d.seq) DESC;
