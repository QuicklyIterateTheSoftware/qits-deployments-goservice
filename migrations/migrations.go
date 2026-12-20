// Package migrations holds the shared qits_deployments schema as V<NNNN>__<name>.sql files.
// V0001__init.sql is fully idempotent (CREATE TABLE/INDEX IF NOT EXISTS) so it initializes a fresh
// embedded Postgres in tests and safely adopts the existing Java Flyway V1..V33 database in prod.
package migrations

import "embed"

// FS holds every SQL migration file.
//
//go:embed *.sql
var FS embed.FS
