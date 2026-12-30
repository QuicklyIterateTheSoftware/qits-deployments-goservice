-- What the live stream (internal/feed, qits-5603) compares to see a change.

-- name: ListDeploymentPrints :many
-- A print of each deployment request and deployment that is recent or not over: it differs once
-- something wrote the row, by whichever process, and a row that got old or came to its end is not
-- here any more. A row's xmin changes with every write of it. The project is the one of the request,
-- for a deployment that of its application's newest request, by its id or slug as it was stored. A move
-- (qits-5939) differs with each step, and when it waits for an answer.
WITH d AS (
    SELECT p.id, p.application_name, p.xmin::text AS print
    FROM pd_deployment p
    WHERE p.created_at >= sqlc.arg(since) OR p.status IN ('QUEUED', 'STARTING', 'SPEC_UNREADABLE', 'ACTIVE')
), newest AS MATERIALIZED (
    SELECT a.application_name,
           (SELECT n.project_id FROM pd_deployment_request n
            WHERE n.application_name = a.application_name ORDER BY n.seq DESC LIMIT 1) AS project_id
    FROM (SELECT DISTINCT d.application_name FROM d) a
)
SELECT ('r/' || r.id)::text AS id, r.application_name, r.project_id,
       concat_ws('/', r.xmin::text, a.xmin::text)::text AS print
FROM pd_deployment_request r
LEFT JOIN pd_auto_resolve a ON a.request_id = r.id
WHERE r.created_at >= sqlc.arg(since) OR r.gate_settled_at IS NULL
UNION ALL
SELECT ('d/' || d.id)::text, d.application_name, newest.project_id, d.print
FROM d JOIN newest ON newest.application_name = d.application_name
UNION ALL
SELECT ('m/' || m.id)::text, m.application_name,
       (SELECT n.project_id FROM pd_deployment_request n
        WHERE n.application_name = m.application_name ORDER BY n.seq DESC LIMIT 1),
       concat_ws('/', m.step, m.result, m.silent_since)::text
FROM pd_move m
WHERE m.created_at >= sqlc.arg(since) OR m.result IS NULL;
