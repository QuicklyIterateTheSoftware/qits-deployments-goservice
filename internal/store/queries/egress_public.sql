-- Feature 6: Egress Declarations & Grant Table, Public Claims & Claim Table, Publish Owners.

-- name: UpsertEgressDeclaration :exec
INSERT INTO pd_egress_declaration (id, application_name, version, routes, refused, read_at)
VALUES ($1, $2, $3, $4, $5, $6)
ON CONFLICT (id) DO UPDATE
SET routes = EXCLUDED.routes,
    refused = EXCLUDED.refused,
    read_at = EXCLUDED.read_at;

-- name: GetEgressDeclaration :one
SELECT id, application_name, version, routes, refused, read_at
FROM pd_egress_declaration
WHERE id = $1;

-- name: ListEgressDeclarationsByIDs :many
SELECT id, application_name, version, routes, refused, read_at
FROM pd_egress_declaration
WHERE id = ANY($1::text[]);

-- name: GetEgressGrantTable :one
SELECT id, version, content_hash, body, built_at
FROM pd_egress_grant_table
WHERE id = 'egress';

-- name: UpsertEgressGrantTable :exec
INSERT INTO pd_egress_grant_table (id, version, content_hash, body, built_at)
VALUES ('egress', $1, $2, $3, $4)
ON CONFLICT (id) DO UPDATE
SET version = EXCLUDED.version,
    content_hash = EXCLUDED.content_hash,
    body = EXCLUDED.body,
    built_at = EXCLUDED.built_at;

-- name: UpsertPublicDeclaration :exec
INSERT INTO pd_public_declaration (id, application_name, version, claims, refused, read_at)
VALUES ($1, $2, $3, $4, $5, $6)
ON CONFLICT (id) DO UPDATE
SET claims = EXCLUDED.claims,
    refused = EXCLUDED.refused,
    read_at = EXCLUDED.read_at;

-- name: GetPublicDeclaration :one
SELECT id, application_name, version, claims, refused, read_at
FROM pd_public_declaration
WHERE id = $1;

-- name: ListPublicDeclarationsByIDs :many
SELECT id, application_name, version, claims, refused, read_at
FROM pd_public_declaration
WHERE id = ANY($1::text[]);

-- name: GetPublicClaimTable :one
SELECT id, version, content_hash, body, built_at
FROM pd_public_claim_table
WHERE id = 'public';

-- name: UpsertPublicClaimTable :exec
INSERT INTO pd_public_claim_table (id, version, content_hash, body, built_at)
VALUES ('public', $1, $2, $3, $4)
ON CONFLICT (id) DO UPDATE
SET version = EXCLUDED.version,
    content_hash = EXCLUDED.content_hash,
    body = EXCLUDED.body,
    built_at = EXCLUDED.built_at;

-- name: ListPublishOwnersByEnvironment :many
SELECT id, environment_id, port_key, application_name, yielded_by, recorded_at
FROM pd_publish_owner
WHERE environment_id = $1
ORDER BY port_key ASC;

-- name: UpsertPublishOwner :exec
INSERT INTO pd_publish_owner (id, environment_id, port_key, application_name, yielded_by, recorded_at)
VALUES ($1, $2, $3, $4, $5, $6)
ON CONFLICT (environment_id, port_key) DO UPDATE
SET application_name = EXCLUDED.application_name,
    yielded_by = EXCLUDED.yielded_by,
    recorded_at = EXCLUDED.recorded_at;

-- name: DeletePublishOwnerByID :exec
DELETE FROM pd_publish_owner WHERE id = $1;
