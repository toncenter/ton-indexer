package contract

import _ "embed"

//go:embed openapi.yaml
var specification string

// Specification returns the OpenAPI 3.1 document used to generate this package.
func Specification() []byte { return []byte(specification) }
