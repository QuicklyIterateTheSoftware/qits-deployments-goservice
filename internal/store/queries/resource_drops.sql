-- qits-4313: drop dates of retired applications' databases.
-- "Retired" here: the newest deployment of the application in the row's environment is
-- DECOMMISSIONED and none of its deployments is live or on its way.

-- name: MarkResourcesForDrop :many
INSERT INTO pd_resource_drop (resource_id, drop_after, marked_at, reason)
SELECT r.id, sqlc.arg(drop_after)::timestamptz, sqlc.arg(marked_at)::timestamptz, sqlc.arg(reason)::varchar
FROM pd_resource r
WHERE r.resource_type = 'postgresql'
  AND r.application_name = sqlc.arg(application_name)
  AND r.environment_name = sqlc.arg(environment_name)
ON CONFLICT (resource_id) DO NOTHING
RETURNING resource_id, drop_after;

-- A database that the sweep is deleting right now is not held any more: see ClaimResourceDrop.
-- name: HoldResourceDrops :exec
INSERT INTO pd_resource_drop (resource_id, drop_after, marked_at, reason)
SELECT r.id, sqlc.arg(drop_after)::timestamptz, sqlc.arg(marked_at)::timestamptz, sqlc.arg(reason)::varchar
FROM pd_resource r
WHERE r.resource_type = 'postgresql'
  AND r.application_name = sqlc.arg(application_name)
  AND r.environment_name = sqlc.arg(environment_name)
ON CONFLICT (resource_id) DO UPDATE
SET drop_after = EXCLUDED.drop_after, marked_at = EXCLUDED.marked_at, reason = EXCLUDED.reason
WHERE pd_resource_drop.reason <> 'dropping';

-- name: IsDroppingResourcesOf :one
SELECT EXISTS (
    SELECT 1
    FROM pd_resource_drop x JOIN pd_resource r ON r.id = x.resource_id
    WHERE x.reason = 'dropping'
      AND r.application_name = sqlc.arg(application_name)
      AND r.environment_name = sqlc.arg(environment_name));

-- The sweep takes a due row before it deletes anything. From then on no hold and no approved
-- deployment is accepted. The application has to be retired still: a deployment may have been
-- recorded since the sweep began.
-- name: ClaimResourceDrop :execrows
UPDATE pd_resource_drop x
SET reason = 'dropping'
FROM pd_resource r
WHERE x.resource_id = sqlc.arg(resource_id) AND x.reason <> 'held' AND x.drop_after <= sqlc.arg(now)::timestamptz
  AND r.id = x.resource_id
  AND (x.reason = 'dropping' OR (SELECT d.status
       FROM pd_deployment d JOIN pd_environment e ON e.id = d.environment_id
       WHERE d.application_name = r.application_name AND e.name = r.environment_name
       ORDER BY d.seq DESC LIMIT 1) = 'DECOMMISSIONED')
  AND NOT EXISTS (
      SELECT 1
      FROM pd_deployment d JOIN pd_environment e ON e.id = d.environment_id
      WHERE d.application_name = r.application_name AND e.name = r.environment_name
        AND d.status IN ('ACTIVE', 'SCALED_TO_ZERO', 'QUEUED', 'STARTING'));

-- A deployment recorded beside the worker takes the dates away in its own transaction. The claim
-- above then finds no row, or this waits for the claim and leaves the row.
-- name: ClearResourceDropDatesOf :exec
DELETE FROM pd_resource_drop x
USING pd_resource r
WHERE r.id = x.resource_id
  AND x.reason NOT IN ('held', 'dropping')
  AND r.application_name = sqlc.arg(application_name)
  AND r.environment_name = sqlc.arg(environment_name);

-- A plain retirement asked for again: a deployment from before it ends the hold no more.
-- name: RenewResourceDropHolds :exec
UPDATE pd_resource_drop x
SET marked_at = sqlc.arg(marked_at)::timestamptz
FROM pd_resource r
WHERE r.id = x.resource_id
  AND x.reason = 'held'
  AND r.application_name = sqlc.arg(application_name)
  AND r.environment_name = sqlc.arg(environment_name);

-- name: UnclaimResourceDrop :exec
UPDATE pd_resource_drop
SET reason = sqlc.arg(reason)::varchar
WHERE resource_id = sqlc.arg(resource_id) AND reason = 'dropping';

-- name: ReleaseResourceDropHolds :exec
DELETE FROM pd_resource_drop x
USING pd_resource r
WHERE r.id = x.resource_id
  AND x.reason = sqlc.arg(reason)::varchar
  AND r.application_name = sqlc.arg(application_name)
  AND r.environment_name = sqlc.arg(environment_name);

-- name: ListResourceDropsOfApplication :many
SELECT r.id, r.database_name, x.drop_after, x.reason
FROM pd_resource_drop x
JOIN pd_resource r ON r.id = x.resource_id
WHERE r.application_name = sqlc.arg(application_name)
  AND r.environment_name = sqlc.arg(environment_name)
  AND r.database_name IS NOT NULL
ORDER BY r.database_name ASC, r.id ASC;

-- name: MarkRetiredResourcesForDrop :many
INSERT INTO pd_resource_drop (resource_id, drop_after, marked_at, reason)
SELECT r.id, sqlc.arg(drop_after)::timestamptz, sqlc.arg(marked_at)::timestamptz, sqlc.arg(reason)::varchar
FROM pd_resource r
WHERE r.resource_type = 'postgresql'
  AND r.environment_name IS NOT NULL
  AND (SELECT d.status
       FROM pd_deployment d JOIN pd_environment e ON e.id = d.environment_id
       WHERE d.application_name = r.application_name AND e.name = r.environment_name
       ORDER BY d.seq DESC LIMIT 1) = 'DECOMMISSIONED'
  AND NOT EXISTS (
      SELECT 1
      FROM pd_deployment d JOIN pd_environment e ON e.id = d.environment_id
      WHERE d.application_name = r.application_name AND e.name = r.environment_name
        AND d.status IN ('ACTIVE', 'SCALED_TO_ZERO', 'QUEUED', 'STARTING'))
ON CONFLICT (resource_id) DO NOTHING
RETURNING resource_id, drop_after;

-- A hold ends only once a deployment made after it is live. A release that waits, is skipped or
-- fails does not end it: the next sweep would give the database a date that nobody asked for.
-- A drop already underway ('dropping') is left for the sweep to finish.
-- name: UnmarkLiveResourceDrops :many
WITH gone AS (
    DELETE FROM pd_resource_drop x
    WHERE (x.reason = 'held' AND EXISTS (
        SELECT 1
        FROM pd_resource r
        JOIN pd_deployment d ON d.application_name = r.application_name
        JOIN pd_environment e ON e.id = d.environment_id AND e.name = r.environment_name
        WHERE r.id = x.resource_id
          AND d.status IN ('ACTIVE', 'SCALED_TO_ZERO')
          AND d.created_at > x.marked_at))
    OR (x.reason NOT IN ('held', 'dropping') AND x.resource_id IN (
        SELECT r.id
        FROM pd_resource r
        WHERE NOT (
            r.resource_type = 'postgresql'
            AND r.environment_name IS NOT NULL
            AND COALESCE((SELECT d.status
                 FROM pd_deployment d JOIN pd_environment e ON e.id = d.environment_id
                 WHERE d.application_name = r.application_name AND e.name = r.environment_name
                 ORDER BY d.seq DESC LIMIT 1) = 'DECOMMISSIONED', false)
            AND NOT EXISTS (
                SELECT 1
                FROM pd_deployment d JOIN pd_environment e ON e.id = d.environment_id
                WHERE d.application_name = r.application_name AND e.name = r.environment_name
                  AND d.status IN ('ACTIVE', 'SCALED_TO_ZERO', 'QUEUED', 'STARTING')))))
    RETURNING x.resource_id
)
SELECT r.id, r.application_name, r.environment_name, r.database_name
FROM pd_resource r
JOIN gone ON gone.resource_id = r.id
ORDER BY r.application_name ASC, r.id ASC;

-- name: DeleteOrphanResourceDrops :execrows
DELETE FROM pd_resource_drop x
WHERE NOT EXISTS (SELECT 1 FROM pd_resource r WHERE r.id = x.resource_id);

-- name: ClearResourceDrop :execrows
DELETE FROM pd_resource_drop WHERE resource_id = $1;

-- name: ClearResourceDropDate :execrows
DELETE FROM pd_resource_drop WHERE resource_id = $1 AND reason <> 'held';

-- name: GetResourceDrop :one
SELECT resource_id, drop_after, marked_at, reason
FROM pd_resource_drop
WHERE resource_id = $1;

-- name: ListDueResourceDrops :many
SELECT r.id, r.application_name, r.environment_name, r.database_name, r.role_name,
       x.drop_after, x.reason
FROM pd_resource_drop x
JOIN pd_resource r ON r.id = x.resource_id
WHERE x.drop_after <= sqlc.arg(now)::timestamptz
ORDER BY x.drop_after ASC, r.id ASC;

-- A row with no environment claims its database in every environment,
-- the same rule the provisioner uses.
-- name: ListResourcesInEnvironment :many
SELECT r.id, r.application_name, r.resource_type, r.database_name, r.role_name,
       x.drop_after, x.reason AS drop_reason
FROM pd_resource r
LEFT JOIN pd_resource_drop x ON x.resource_id = r.id
WHERE r.environment_name = sqlc.narg(environment_name)::varchar OR r.environment_name IS NULL
ORDER BY r.application_name ASC, r.resource_name ASC;
