package docs

import _ "embed"

// OpenAPIFile is the path to the service's committed OpenAPI specification relative to repository root.
const OpenAPIFile = "docs/openapi.yml"

// OpenAPI is the embedded OpenAPI specification served at /deployments/q/openapi.
//
//go:embed openapi.yml
var OpenAPI []byte
