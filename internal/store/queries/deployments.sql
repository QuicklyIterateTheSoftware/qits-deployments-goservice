-- Feature 4: Deployments, Deployment Requests, Owed Releases, and Decommissions.

-- name: InsertDeployment :one
INSERT INTO pd_deployment (
    id, application_name, environment_id, commit_sha, run_id, status,
    container_name, detail, created_at, finished_at, causation_id,
    routes, upstream_port, navigation_label, navigation_position,
    browser_host, navigation_entries, api_docs, version, interrupted, retired_settings, owed_id,
    rollback_floor, rollback_floor_reason
)
VALUES (
    $1, $2, $3, $4, $5, $6,
    $7, $8, $9, $10, $11,
    $12, $13, $14, $15,
    $16, $17, $18, $19, $20, $21, $22,
    $23, $24
)
RETURNING id, application_name, environment_id, commit_sha, run_id, status,
          container_name, detail, created_at, finished_at, seq, causation_id,
          routes, upstream_port, navigation_label, navigation_position,
          browser_host, navigation_entries, api_docs, version, interrupted, retired_settings, owed_id,
          rollback_floor, rollback_floor_reason;

-- name: GetDeploymentByID :one
SELECT id, application_name, environment_id, commit_sha, run_id, status,
       container_name, detail, created_at, finished_at, seq, causation_id,
       routes, upstream_port, navigation_label, navigation_position,
       browser_host, navigation_entries, api_docs, version, interrupted, retired_settings, owed_id,
       rollback_floor, rollback_floor_reason
FROM pd_deployment
WHERE id = $1;

-- name: ListDeploymentsForPlaceDesc :many
SELECT id, application_name, environment_id, commit_sha, run_id, status,
       container_name, detail, created_at, finished_at, seq, causation_id,
       routes, upstream_port, navigation_label, navigation_position,
       browser_host, navigation_entries, api_docs, version, interrupted, retired_settings, owed_id,
       rollback_floor, rollback_floor_reason
FROM pd_deployment
WHERE application_name = $1
  AND environment_id IS NOT DISTINCT FROM sqlc.narg('environment_id')::varchar
ORDER BY seq DESC;

-- name: ListInFlightDeployments :many
SELECT id, application_name, environment_id, commit_sha, run_id, status,
       container_name, detail, created_at, finished_at, seq, causation_id,
       routes, upstream_port, navigation_label, navigation_position,
       browser_host, navigation_entries, api_docs, version, interrupted, retired_settings, owed_id,
       rollback_floor, rollback_floor_reason
FROM pd_deployment
WHERE status IN ('QUEUED', 'STARTING')
ORDER BY seq ASC;

-- name: ListHeldSpecDeployments :many
SELECT id, application_name, environment_id, commit_sha, run_id, status,
       container_name, detail, created_at, finished_at, seq, causation_id,
       routes, upstream_port, navigation_label, navigation_position,
       browser_host, navigation_entries, api_docs, version, interrupted, retired_settings, owed_id,
       rollback_floor, rollback_floor_reason
FROM pd_deployment
WHERE status = 'SPEC_UNREADABLE'
ORDER BY seq ASC;

-- name: ListActiveDeployments :many
SELECT id, application_name, environment_id, commit_sha, run_id, status,
       container_name, detail, created_at, finished_at, seq, causation_id,
       routes, upstream_port, navigation_label, navigation_position,
       browser_host, navigation_entries, api_docs, version, interrupted, retired_settings, owed_id,
       rollback_floor, rollback_floor_reason
FROM pd_deployment
WHERE status = 'ACTIVE'
ORDER BY seq DESC;

-- name: ListActiveAndDeployingDeployments :many
SELECT id, application_name, environment_id, commit_sha, run_id, status,
       container_name, detail, created_at, finished_at, seq, causation_id,
       routes, upstream_port, navigation_label, navigation_position,
       browser_host, navigation_entries, api_docs, version, interrupted, retired_settings, owed_id,
       rollback_floor, rollback_floor_reason
FROM pd_deployment
WHERE status IN ('ACTIVE', 'QUEUED', 'STARTING')
ORDER BY seq ASC;

-- name: ListLatestObservableDeployments :many
SELECT id, application_name, environment_id, commit_sha, run_id, status,
       container_name, detail, created_at, finished_at, seq, causation_id,
       routes, upstream_port, navigation_label, navigation_position,
       browser_host, navigation_entries, api_docs, version, interrupted, retired_settings, owed_id,
       rollback_floor, rollback_floor_reason
FROM pd_deployment
WHERE id IN (
    SELECT DISTINCT ON (application_name, environment_id) id
    FROM pd_deployment
    WHERE container_name IS NOT NULL OR status = 'DECOMMISSIONED'
    ORDER BY application_name, environment_id, seq DESC
) OR id IN (
    SELECT DISTINCT ON (application_name, environment_id) id
    FROM pd_deployment
    WHERE status = 'ACTIVE'
    ORDER BY application_name, environment_id, seq DESC
) OR id IN (
    SELECT id FROM (
        SELECT DISTINCT ON (application_name, environment_id) id, status
        FROM pd_deployment
        WHERE status IN ('ACTIVE', 'SCALED_TO_ZERO', 'GONE', 'DECOMMISSIONED')
        ORDER BY application_name, environment_id, seq DESC
    ) latest_settled
    WHERE status IN ('SCALED_TO_ZERO', 'GONE')
)
ORDER BY application_name, environment_id, seq DESC;

-- name: ListDeploymentsByApplicationDesc :many
SELECT id, application_name, environment_id, commit_sha, run_id, status,
       container_name, detail, created_at, finished_at, seq, causation_id,
       routes, upstream_port, navigation_label, navigation_position,
       browser_host, navigation_entries, api_docs, version, interrupted, retired_settings, owed_id,
       rollback_floor, rollback_floor_reason
FROM pd_deployment
WHERE application_name = $1
ORDER BY seq DESC;

-- name: UpdateDeploymentStatus :exec
UPDATE pd_deployment
SET status = $2,
    detail = $3,
    finished_at = $4,
    interrupted = $5
WHERE id = $1;

-- name: ListDeploymentsToWatchForCrashes :many
-- Not those whose crash is noted already.
SELECT id, application_name, environment_id, commit_sha, run_id, status,
       container_name, detail, created_at, finished_at, seq, causation_id,
       routes, upstream_port, navigation_label, navigation_position,
       browser_host, navigation_entries, api_docs, version, interrupted, retired_settings, owed_id,
       rollback_floor, rollback_floor_reason
FROM pd_deployment
WHERE status = 'ACTIVE'
  AND container_name <> ''
  AND finished_at > $1
  AND coalesce(detail, '') NOT LIKE '%[crashed at %'
ORDER BY seq ASC;

-- name: NoteCrashOfDeployment :exec
UPDATE pd_deployment
SET detail = concat_ws(E'\n', nullif(detail, ''), sqlc.arg(note)::text)
WHERE id = sqlc.arg(id)
  AND status = 'ACTIVE';

-- name: UpdateDeploymentContainerName :exec
UPDATE pd_deployment
SET container_name = $2
WHERE id = $1;

-- name: SetDeploymentSpec :exec
UPDATE pd_deployment
SET commit_sha = $2,
    routes = $3,
    upstream_port = $4,
    browser_host = $5,
    api_docs = $6,
    rollback_floor = $7,
    rollback_floor_reason = $8
WHERE id = $1;

-- name: UpdateDeploymentRetiredSettings :exec
UPDATE pd_deployment
SET retired_settings = $2
WHERE id = $1;

-- name: DecommissionActiveDeploymentsForPlace :exec
UPDATE pd_deployment
SET status = 'DECOMMISSIONED',
    finished_at = COALESCE(finished_at, $2)
WHERE application_name = $1
  AND environment_id IS NOT DISTINCT FROM sqlc.narg('environment_id')::varchar
  AND status = 'ACTIVE'
  AND id <> $3;

-- name: UpdateDeploymentDetailOnly :exec
UPDATE pd_deployment
SET detail = $2
WHERE id = $1;

-- name: AppendDeploymentDetail :exec
UPDATE pd_deployment
SET detail = CASE WHEN COALESCE(detail, '') = '' THEN @line::text ELSE detail || E'\n' || @line::text END
WHERE id = @id;

-- name: InsertDeploymentRequest :one
INSERT INTO pd_deployment_request (
    id, causation_id, application_name, version, environment_id,
    package_name, repo_id, project_id, quality_gate, gate_detail,
    deployment_id, created_at, gate_settled_at, priority, variant,
    deploy_hold, release_request_qualified_id, approved_by, approved_at,
    declined_by, declined_at, declared_variants, hold_issue,
    hold_issue_resolved_at, repo_name, refusal_announced_at, owed_id, commit_sha
)
VALUES (
    $1, $2, $3, $4, $5,
    $6, $7, $8, $9, $10,
    $11, $12, $13, $14, $15,
    $16, $17, $18, $19,
    $20, $21, $22, $23,
    $24, $25, $26, $27, $28
)
RETURNING id, causation_id, application_name, version, environment_id,
          package_name, repo_id, project_id, quality_gate, gate_detail,
          deployment_id, created_at, gate_settled_at, seq, priority, variant,
          deploy_hold, release_request_qualified_id, approved_by, approved_at,
          declined_by, declined_at, declared_variants, hold_issue,
          hold_issue_resolved_at, repo_name, refusal_announced_at, waiting_endpoints, replaces_deployment_id, owed_id, commit_sha;

-- name: GetDeploymentRequestByID :one
SELECT id, causation_id, application_name, version, environment_id,
       package_name, repo_id, project_id, quality_gate, gate_detail,
       deployment_id, created_at, gate_settled_at, seq, priority, variant,
       deploy_hold, release_request_qualified_id, approved_by, approved_at,
       declined_by, declined_at, declared_variants, hold_issue,
       hold_issue_resolved_at, repo_name, refusal_announced_at, waiting_endpoints, replaces_deployment_id, owed_id, commit_sha
FROM pd_deployment_request
WHERE id = $1;

-- name: GetDeploymentRequestByIDForUpdate :one
SELECT id, causation_id, application_name, version, environment_id,
       package_name, repo_id, project_id, quality_gate, gate_detail,
       deployment_id, created_at, gate_settled_at, seq, priority, variant,
       deploy_hold, release_request_qualified_id, approved_by, approved_at,
       declined_by, declined_at, declared_variants, hold_issue,
       hold_issue_resolved_at, repo_name, refusal_announced_at, waiting_endpoints, replaces_deployment_id, owed_id, commit_sha
FROM pd_deployment_request
WHERE id = $1
FOR UPDATE;

-- name: ListDeploymentRequestsByEnvironment :many
SELECT id, causation_id, application_name, version, environment_id,
       package_name, repo_id, project_id, quality_gate, gate_detail,
       deployment_id, created_at, gate_settled_at, seq, priority, variant,
       deploy_hold, release_request_qualified_id, approved_by, approved_at,
       declined_by, declined_at, declared_variants, hold_issue,
       hold_issue_resolved_at, repo_name, refusal_announced_at, waiting_endpoints, replaces_deployment_id, owed_id, commit_sha
FROM pd_deployment_request
WHERE environment_id = $1
  AND ($2::text = '' OR application_name = $2)
ORDER BY seq DESC;

-- name: ListDeploymentRequestsByProjects :many
SELECT id, causation_id, application_name, version, environment_id,
       package_name, repo_id, project_id, quality_gate, gate_detail,
       deployment_id, created_at, gate_settled_at, seq, priority, variant,
       deploy_hold, release_request_qualified_id, approved_by, approved_at,
       declined_by, declined_at, declared_variants, hold_issue,
       hold_issue_resolved_at, repo_name, refusal_announced_at, waiting_endpoints, replaces_deployment_id, owed_id, commit_sha
FROM pd_deployment_request
WHERE project_id = ANY($1::text[])
ORDER BY seq DESC;

-- name: ListHeldDeploymentRequests :many
SELECT id, causation_id, application_name, version, environment_id,
       package_name, repo_id, project_id, quality_gate, gate_detail,
       deployment_id, created_at, gate_settled_at, seq, priority, variant,
       deploy_hold, release_request_qualified_id, approved_by, approved_at,
       declined_by, declined_at, declared_variants, hold_issue,
       hold_issue_resolved_at, repo_name, refusal_announced_at, waiting_endpoints, replaces_deployment_id, owed_id, commit_sha
FROM pd_deployment_request
WHERE deploy_hold AND gate_settled_at IS NULL AND quality_gate <> 'MET'
  AND (@application_name::text = '' OR application_name = @application_name)
ORDER BY seq DESC;

-- name: ListDeploymentRequestsByRepoVersion :many
SELECT id, causation_id, application_name, version, environment_id,
       package_name, repo_id, project_id, quality_gate, gate_detail,
       deployment_id, created_at, gate_settled_at, seq, priority, variant,
       deploy_hold, release_request_qualified_id, approved_by, approved_at,
       declined_by, declined_at, declared_variants, hold_issue,
       hold_issue_resolved_at, repo_name, refusal_announced_at, waiting_endpoints, replaces_deployment_id, owed_id, commit_sha
FROM pd_deployment_request
WHERE repo_id = $1 AND version = $2
  AND ($3::bool OR variant IS NULL)
ORDER BY seq DESC;

-- name: ListDeploymentRequestsByReposVersion :many
SELECT id, causation_id, application_name, version, environment_id,
       package_name, repo_id, project_id, quality_gate, gate_detail,
       deployment_id, created_at, gate_settled_at, seq, priority, variant,
       deploy_hold, release_request_qualified_id, approved_by, approved_at,
       declined_by, declined_at, declared_variants, hold_issue,
       hold_issue_resolved_at, repo_name, refusal_announced_at, waiting_endpoints, replaces_deployment_id, owed_id, commit_sha
FROM pd_deployment_request
WHERE repo_id = ANY($1::text[]) AND version = $2
  AND ($3::bool OR variant IS NULL)
ORDER BY seq DESC;

-- name: ListDeploymentRequestsByReleaseQualifiedIDForUpdate :many
SELECT id, causation_id, application_name, version, environment_id,
       package_name, repo_id, project_id, quality_gate, gate_detail,
       deployment_id, created_at, gate_settled_at, seq, priority, variant,
       deploy_hold, release_request_qualified_id, approved_by, approved_at,
       declined_by, declined_at, declared_variants, hold_issue,
       hold_issue_resolved_at, repo_name, refusal_announced_at, waiting_endpoints, replaces_deployment_id, owed_id, commit_sha
FROM pd_deployment_request
WHERE release_request_qualified_id = $1
ORDER BY seq ASC
FOR UPDATE;

-- name: ListDistinctVersionsForApplication :many
SELECT DISTINCT version
FROM pd_deployment_request
WHERE application_name = $1 AND version IS NOT NULL;

-- name: FindApprovedDeploymentRequest :one
SELECT id, approved_by
FROM pd_deployment_request
WHERE application_name = $1
  AND environment_id IS NOT DISTINCT FROM sqlc.narg('environment_id')::varchar
  AND version = $2
  AND approved_at IS NOT NULL
ORDER BY seq DESC
LIMIT 1;

-- name: FindDeploymentRequestByDeploymentID :one
SELECT id, causation_id, application_name, version, environment_id,
       package_name, repo_id, project_id, quality_gate, gate_detail,
       deployment_id, created_at, gate_settled_at, seq, priority, variant,
       deploy_hold, release_request_qualified_id, approved_by, approved_at,
       declined_by, declined_at, declared_variants, hold_issue,
       hold_issue_resolved_at, repo_name, refusal_announced_at, waiting_endpoints, replaces_deployment_id, owed_id, commit_sha
FROM pd_deployment_request
WHERE deployment_id = $1
LIMIT 1;

-- name: FindNewestDeploymentRequestForAppVersion :one
SELECT id, causation_id, application_name, version, environment_id,
       package_name, repo_id, project_id, quality_gate, gate_detail,
       deployment_id, created_at, gate_settled_at, seq, priority, variant,
       deploy_hold, release_request_qualified_id, approved_by, approved_at,
       declined_by, declined_at, declared_variants, hold_issue,
       hold_issue_resolved_at, repo_name, refusal_announced_at, waiting_endpoints, replaces_deployment_id, owed_id, commit_sha
FROM pd_deployment_request
WHERE application_name = $1 AND version = $2
ORDER BY seq DESC
LIMIT 1;

-- name: ListProjectsOfVersion :many
-- The projects that released a version of an application, by id or slug as they were stored. With ran,
-- only by requests whose deployment reached the orchestrator, so not by a refused one.
SELECT DISTINCT r.project_id
FROM pd_deployment_request r
LEFT JOIN pd_deployment d ON d.id = r.deployment_id
WHERE r.application_name = sqlc.arg(application_name) AND r.version = sqlc.arg(version)
  AND r.project_id IS NOT NULL
  AND (NOT sqlc.arg(ran)::bool OR COALESCE(d.container_name, '') <> '');

-- name: ListUnsettledDeploymentRequestsForApp :many
SELECT id, environment_id
FROM pd_deployment_request
WHERE application_name = $1 AND gate_settled_at IS NULL;

-- name: ListRequestsOfRelease :many
-- What is recorded for a release: the requests of its package (own), and those that its application
-- has at this version from elsewhere, such as the manual door.
SELECT r.application_name, r.environment_id, r.variant, r.declared_variants,
       COALESCE(r.repo_id = sqlc.arg(repo_id)::varchar AND r.package_name IS NOT DISTINCT FROM sqlc.narg(package_name)::varchar, false)::bool AS own,
       (r.deploy_hold AND r.declined_at IS NOT NULL)::bool AS declined,
       COALESCE(d.interrupted AND d.status = 'FAILED', false)::bool AS interrupted
FROM pd_deployment_request r
LEFT JOIN pd_deployment d ON d.id = r.deployment_id
WHERE r.version = sqlc.arg(version)
  AND (r.application_name = sqlc.arg(application_name)
       OR (r.repo_id = sqlc.arg(repo_id)::varchar AND r.package_name IS NOT DISTINCT FROM sqlc.narg(package_name)::varchar))
ORDER BY r.seq DESC;

-- name: ListRequestsOfAsk :many
-- What is recorded for a release that somebody asked for by hand: only what that ask requested.
SELECT r.application_name, r.environment_id, r.variant, r.declared_variants,
       true::bool AS own,
       (r.deploy_hold AND r.declined_at IS NOT NULL)::bool AS declined,
       COALESCE(d.interrupted AND d.status = 'FAILED', false)::bool AS interrupted
FROM pd_deployment_request r
LEFT JOIN pd_deployment d ON d.id = r.deployment_id
WHERE r.owed_id = sqlc.arg(owed_id)::varchar
ORDER BY r.seq DESC;

-- name: ApproveDeploymentRequestRow :exec
UPDATE pd_deployment_request
SET quality_gate = 'MET',
    gate_detail = $2,
    gate_settled_at = $3,
    approved_by = $4,
    approved_at = $3,
    deployment_id = $5
WHERE id = $1;

-- name: DeclineDeploymentRequestRow :exec
UPDATE pd_deployment_request
SET quality_gate = 'UNMET',
    gate_detail = $2,
    gate_settled_at = $3,
    declined_by = $4,
    declined_at = $3
WHERE id = $1;

-- name: ListHeldRequestsNeedingIssue :many
SELECT id, causation_id, application_name, version, environment_id,
       package_name, repo_id, project_id, quality_gate, gate_detail,
       deployment_id, created_at, gate_settled_at, seq, priority, variant,
       deploy_hold, release_request_qualified_id, approved_by, approved_at,
       declined_by, declined_at, declared_variants, hold_issue,
       hold_issue_resolved_at, repo_name, refusal_announced_at, waiting_endpoints, replaces_deployment_id, owed_id, commit_sha
FROM pd_deployment_request
WHERE deploy_hold AND gate_settled_at IS NULL AND quality_gate <> 'MET' AND hold_issue IS NULL
  -- one that starts by itself needs nobody
  AND NOT EXISTS (SELECT 1 FROM pd_auto_resolve a WHERE a.request_id = pd_deployment_request.id AND a.state = 'WAITING')
ORDER BY seq ASC;

-- name: ListHeldRequestsWithoutCommit :many
SELECT id, application_name, version, repo_id, project_id, repo_name
FROM pd_deployment_request
WHERE deploy_hold AND gate_settled_at IS NULL AND quality_gate <> 'MET' AND commit_sha IS NULL AND repo_id <> ''
ORDER BY seq ASC;

-- name: SetDeploymentRequestCommit :exec
UPDATE pd_deployment_request
SET commit_sha = @commit_sha::text
WHERE id = @id AND commit_sha IS NULL;

-- name: ListOpenHoldIssues :many
SELECT id, causation_id, application_name, version, environment_id,
       package_name, repo_id, project_id, quality_gate, gate_detail,
       deployment_id, created_at, gate_settled_at, seq, priority, variant,
       deploy_hold, release_request_qualified_id, approved_by, approved_at,
       declined_by, declined_at, declared_variants, hold_issue,
       hold_issue_resolved_at, repo_name, refusal_announced_at, waiting_endpoints, replaces_deployment_id, owed_id, commit_sha
FROM pd_deployment_request
WHERE hold_issue IS NOT NULL AND hold_issue_resolved_at IS NULL
ORDER BY seq ASC;

-- name: SetDeploymentRequestHoldIssue :exec
UPDATE pd_deployment_request
SET hold_issue = $2
WHERE id = $1 AND hold_issue IS NULL;

-- name: ResolveDeploymentRequestHoldIssue :exec
UPDATE pd_deployment_request
SET hold_issue_resolved_at = $2
WHERE id = $1 AND hold_issue_resolved_at IS NULL;

-- name: UpsertOwedRelease :one
INSERT INTO pd_owed_release (
    id, causation_id, event_id, application_name, version, package_name,
    repo_id, project_id, repo_name, run_id, accepted_by, accepted_at,
    attempts, priority, deploy_hold, release_request_qualified_id
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, 0, $13, $14, $15)
ON CONFLICT (event_id) DO UPDATE
SET accepted_by = EXCLUDED.accepted_by
RETURNING id, causation_id, event_id, application_name, version, package_name,
          repo_id, project_id, repo_name, run_id, accepted_by, accepted_at,
          attempts, settled_at, outcome, detail, seq, priority, deploy_hold,
          release_request_qualified_id, door;

-- name: InsertAsk :one
-- A release that somebody asks for by hand. Nothing is inserted, and no row returned, when its event_id is
-- on record: the row that is there stays as it is, also whose it is.
INSERT INTO pd_owed_release (
    id, causation_id, event_id, application_name, version,
    repo_id, project_id, repo_name, run_id, accepted_by, accepted_at,
    attempts, priority, deploy_hold, release_request_qualified_id, door
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, 0, $12, $13, $14, 'MANUAL')
ON CONFLICT (event_id) DO NOTHING
RETURNING id;

-- name: GetOwedReleaseByEvent :one
SELECT id, repo_id, application_name, version
FROM pd_owed_release
WHERE event_id = $1;

-- name: ListVersionsSinceAsk :many
-- The versions of an application that were accepted or requested after an ask. Of two owed releases the
-- later one has the higher seq. Requests count for themselves, so theirs is compared by the time, which
-- this service gives both. What the ask itself requested is of its own version.
SELECT o.version
FROM pd_owed_release a
JOIN pd_owed_release o ON o.seq > a.seq
WHERE a.id = sqlc.arg(id) AND o.application_name = sqlc.arg(application_name)
UNION
SELECT r.version
FROM pd_owed_release a
JOIN pd_deployment_request r ON r.created_at > a.accepted_at
WHERE a.id = sqlc.arg(id) AND r.application_name = sqlc.arg(application_name);

-- name: ListOrphanedOwedReleases :many
SELECT id, causation_id, event_id, application_name, version, package_name,
       repo_id, project_id, repo_name, run_id, accepted_by, accepted_at,
       attempts, settled_at, outcome, detail, seq, priority, deploy_hold,
       release_request_qualified_id, door
FROM pd_owed_release
WHERE settled_at IS NULL AND (accepted_by IS NULL OR accepted_by <> $1)
ORDER BY seq ASC;

-- name: SettleOwedRelease :exec
UPDATE pd_owed_release
SET settled_at = $2, outcome = $3, detail = $4
WHERE id = $1;

-- name: BeginOwedAttempt :one
-- Counted before the attempt runs, so that one which ends the process is counted too.
UPDATE pd_owed_release
SET attempts = attempts + 1
WHERE id = $1 AND settled_at IS NULL
RETURNING attempts, detail;

-- name: UncountOwedAttempt :exec
-- The attempt came to its end and only has to wait.
UPDATE pd_owed_release
SET attempts = attempts - 1
WHERE id = $1 AND attempts > 0;

-- name: ExplainOwedAttempt :exec
-- Why the counted attempt failed.
UPDATE pd_owed_release
SET detail = $2
WHERE id = $1;

-- name: FillOwedReleaseProject :exec
-- The project of a repository's owed releases that name none.
UPDATE pd_owed_release
SET project_id = @project_id
WHERE repo_id = @repo_id AND project_id IS NULL;

-- name: ListStoredRepositoryNames :many
-- Every name a repository is stored under (qits-5162), with its project: of one repository, or of all
-- when repo is empty.
SELECT repo_id::text AS repo_id, repo_name::text AS repo_name, COALESCE(project_id, '')::text AS project_id
FROM pd_owed_release
WHERE repo_id <> '' AND repo_name <> '' AND (@repo::text = '' OR repo_id = @repo::text)
UNION
SELECT repo_id::text, repo_name::text, COALESCE(project_id, '')::text
FROM pd_deployment_request
WHERE repo_id <> '' AND repo_name <> '' AND (@repo::text = '' OR repo_id = @repo::text)
ORDER BY repo_id, repo_name, project_id;

-- name: ReplaceRepositoryName :one
-- Replaces the name of a repository, settled releases and old requests included, and counts the rows. A
-- row without a name keeps none.
WITH owed AS (
    UPDATE pd_owed_release SET repo_name = @name::text
    WHERE repo_id = @repo_id::text AND repo_name = @was::text
    RETURNING id
), requested AS (
    UPDATE pd_deployment_request SET repo_name = @name::text
    WHERE repo_id = @repo_id::text AND repo_name = @was::text
    RETURNING id
)
SELECT ((SELECT count(*) FROM owed) + (SELECT count(*) FROM requested))::bigint AS rows;

-- name: ListRepositoryNamesForPackage :many
-- Who released a package: each repository with its project, by id or slug as it was stored.
SELECT DISTINCT repo_name, project_id
FROM pd_owed_release
WHERE package_name = $1;

-- name: InsertDecommission :exec
INSERT INTO pd_decommission (
    id, application_name, environment_id, actor, decommissioned_at,
    repositories, purge_outcome, removed, failure_detail, causation_id
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10);

-- name: DeleteSettingsForPlace :exec
DELETE FROM pd_setting
WHERE application_name = $1 AND environment_name = $2;

-- name: ListNonSecretSettingReferences :many
SELECT application_name, setting_key
FROM pd_setting
WHERE environment_name = $1 AND secret = false AND value = $2
ORDER BY application_name ASC, setting_key ASC;

-- name: LatestBindingRequestOf :one
-- The newest request of an application that names its repository and whose
-- deployment is live (qits-3259): the repository the application is bound to.
SELECT r.repo_id, r.project_id, r.repo_name, r.created_at
FROM pd_deployment_request r
JOIN pd_deployment d ON d.id = r.deployment_id
WHERE r.application_name = $1
  AND r.repo_name IS NOT NULL
  AND d.status IN ('ACTIVE', 'SUPERSEDED', 'SCALED_TO_ZERO')
ORDER BY r.seq DESC
LIMIT 1;

-- name: CountDecommissionsSince :one
SELECT count(*)
FROM pd_decommission
WHERE application_name = $1 AND decommissioned_at > $2;
