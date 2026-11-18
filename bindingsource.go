package edb

import "embed"

// BindingSource contains native declarations for source-based host bindings.
// Consumers select their public types and cache the resulting binding schema.
//
//go:embed valuemeta.go
var BindingSource embed.FS

// TransactionBindingSource supplies the native transaction declarations.
// Consumers select types and the fields/methods needed by their host API.
//
//go:embed db.go tx.go tx_observation.go valuemeta.go opkv.go schemakvo.go schemakvindex.go scan.go schematable.go schemaindex.go schema_any.go opget.go
var TransactionBindingSource embed.FS
