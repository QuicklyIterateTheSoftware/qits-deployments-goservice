-- What the live stream (internal/feed, qits-5603) compares to see a change.

-- name: ListDeploymentPrints :many
-- A print of each deployment request and deployment that is recent or not over: it differs once
-- something wrote the row, by whichever process, and a row that got old or came to its end is not
-- here any more. A row's xmin changes with every write of it. The project is the one of the request,
-- for a deployment that of its application's newest request, by its id or slug as it was stored.
SELECT ('r/' || r.id)::text AS id, r.application_name, r.project_id,
       concat_ws('/', r.xmin::text, a.xmin::text)::text AS print
FROM pd_deployment_request r
LEFT JOIN pd_auto_resolve a ON a.request_id = r.id
WHERE r.created_at >= sqlc.arg(since) OR r.gate_settled_at IS NULL
UNION ALL
SELECT ('d/' || d.id)::text, d.application_name,
       (SELECT n.project_id FROM pd_deployment_request n
        WHERE n.application_name = d.application_name ORDER BY n.seq DESC LIMIT 1),
       d.xmin::text
FROM pd_deployment d
WHERE d.created_at >= sqlc.arg(since) OR d.status IN ('QUEUED', 'STARTING', 'SPEC_UNREADABLE', 'ACTIVE');
