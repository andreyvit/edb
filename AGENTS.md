# Repository guide

EDB is an in-process Go database: bbolt, concurrent reads, serialized writes.
Keep business logic in ordinary loops; keep storage contracts explicit.

## Layout

- Root `edb`: database, tables, schemas, indexes, transactions and row envelopes.
- `edbindexing`: indexing helpers. `mmap`: platform memory-map helpers.
- `examples/loyalty`: runnable application: tables, indexes, scans, edits; also runs a script and a template.
- `internal/evmbench`: benchmarks and tests that run EVM scripts over real tables.
- `internal/statrow`: generated test model; `go generate ./internal/statrow`.
- `research`: experiments and benchmark controls, not application APIs.

Models, records and row codecs (KVO) come from `github.com/andreyvit/evm`, with
`values`, `nativebind` and the EVM script runtime. EDB imports that module; it
never imports EDB. Document those packages there, not here. Put a test that
needs both a database and a script here.

Keep tests beside code. Keep package entry docs in `README.md`; other Markdown
belongs in root `_docs/` or `<component>/_docs/`. Use descriptive filenames.
Docs state current contracts; dates belong on measurements and audit evidence.

## Tests

```sh
go test ./...                    # bbolt
go test -short ./...             # in-memory test backend
go test -run TestName ./...
go test -coverprofile=cover.out ./...
go tool cover -html=cover.out -o cover.html
```

Run both full and short suites after scan or storage changes. `setup()` in
`db_test.go` selects the backend. If cache permissions block coverage, prefix
Go commands with `env GOCACHE="$PWD/.gocache"`.

`modd` reruns tests on edits (`go install github.com/cortesi/modd/cmd/modd@latest`).

## Storage

- Every operation needs a transaction: `Tx`, `Read` or `Write`.
- `storage.go` defines storage/transaction/bucket/cursor interfaces;
  `storage_bolt.go` and `storage_mem.go` implement them.
- `schema*.go` defines registration; `op*.go` implements operations.
- Keys use `enctuple.go`; `encvalue.go` and `encoding.go` handle row envelopes.
  Tables default to Compact2; `SetStorageFormat` selects Fast2 or MsgPack (required for partial models).
- Table buckets: `tablename/data`, `tablename/i_<indexname>`.
- KV buckets: `kvtname/`, `kvtname_i_<indexname>/`.
- `DB.Bolt()` and `Tx.BoltTx()` expose bbolt; both return nil for memory storage.
- KV scans use `RawRange`: prefix, lower/upper bounds, inclusion and direction.

## Code

Run `gofmt`. Use idiomatic Go names and existing `schema*`, `op*`, `enc*` groupings.
Use named enum types/constants for modes, states and kinds, preferably with
`String()`. Preserve numeric wire values when replacing discriminators.
