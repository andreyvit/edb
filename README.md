# EDB

**An embedded document database for Go, stored in bbolt.**

[![Go reference](https://pkg.go.dev/badge/github.com/andreyvit/edb.svg)](https://pkg.go.dev/github.com/andreyvit/edb)

EDB stores Go structs in a [bbolt](https://github.com/etcd-io/bbolt) file inside your process. You define rows, keys and indexes in Go, and query them with loops. Readers run concurrently; writes run one at a time.

## Why?

A single server in the 2020s can handle an awful lot of a small-to-mid-sized company's workload. You can save on development time, costs and complexity by going back from the cloud to a dedicated unicorn server.

This won't be the right choice *every* time; there's availability and security boundaries to consider, too. But faster time-to-market and smaller development teams are worth a lot, especially for startups.

To realize those benefits, you need an efficient database:

- Fast data access means that, instead of optimizing tricky SQL, you can *loop over your data* with code. Imagine the savings.
- Serialized writes simplify statistics and read-modify-write logic, eliminating a whole class of concurrency errors.

Keep the data in your process. Avoid a network round trip for every lookup. EDB uses a memory-mapped bbolt file, concurrent readers and one writer. Replication, failover and service boundaries remain application decisions.

The same holds for AI-written code. An agent reads the Go types, writes an ordinary loop, and tests the result.

## Install

Requires Go 1.27 or later.

```sh
go get github.com/andreyvit/edb
```

Run the example from a checkout:

```sh
go run ./examples/loyalty
```

Most snippets below come from that [example](examples/loyalty). They use two helpers defined in its source: `must` returns a value or panics on an error, and `ensure` panics on an error.

## Usage

### Define rows and indexes

A row is a struct. Its first field is the primary key: a scalar, or a struct for a composite key. Mark the key `msgpack:"-"` to keep it out of the stored value; EDB restores it when it decodes a row.

```go
type Customer struct {
    ID             uint64   `msgpack:"-" kvo:"-"`
    FirstName      string   `msgpack:"first_name" kvo:"first_name"`
    Email          string   `msgpack:"email" kvo:"email"`
    Tags           []string `msgpack:"tags" kvo:"tags"`
    PointsEarned   int64    `msgpack:"points_earned" kvo:"points_earned"`
    PointsRedeemed int64    `msgpack:"points_redeemed" kvo:"points_redeemed"`
}
```

A table also needs a model: the list of the row's properties, each with a type and a stable numeric code. EDB uses the model to read single fields of a stored row without decoding the row, including in index callbacks. Models, properties and records come from KVO, a package of the [evm](https://github.com/andreyvit/evm) module; see the [KVO documentation](https://github.com/andreyvit/evm/blob/main/kvo/README.md) for that API.

```go
var (
    Models       = kvo.NewSchema()
    CustomerType = kvo.NewEntityType(Models, "customer", reflect.TypeFor[Customer]())

    Customer_FirstName = kvo.NewStringProp[string](Models, 1, "customer:first_name", kvo.TMachineString)
    Customer_Email     = kvo.NewStringProp[string](Models, 2, "customer:email", kvo.TMachineString)
    Customer_Tags      = kvo.NewListProp(Models, 3, "customer:tags",
        kvo.ListOf(kvo.TMachineString), values.StringCodec[string]())
    Customer_PointsEarned   = kvo.NewSignedProp[int64](Models, 4, "customer:points_earned", kvo.TInt64)
    Customer_PointsRedeemed = kvo.NewSignedProp[int64](Models, 5, "customer:points_redeemed", kvo.TInt64)

    CustomerModel = kvo.NewModel(Models, CustomerType, func(b *kvo.ModelBuilder) {
        b.Prop(Customer_FirstName)
        b.Prop(Customer_Email)
        b.Prop(Customer_Tags)
        b.Prop(Customer_PointsEarned)
        b.Prop(Customer_PointsRedeemed)
    })
)
```

Property codes are written to disk by the Fast2 and Compact2 formats. Do not renumber them, and do not reuse a retired code.

`DefineTable` registers a table in a schema. The type parameter of `TableBuilder` is the primary key type; it must match the first field of the row struct.

```go
var (
    DBSchema              = &edb.Schema{}
    customersByEmailIndex *edb.Index[string]
    customersByTagIndex   *edb.Index[string]

    Customers = edb.DefineTable(DBSchema, "customers", CustomerModel, func(b *edb.TableBuilder[uint64]) {
        b.SetStorageFormat(edb.Fast2)
        customersByEmailIndex = b.AddIndex("by_email", edbindexing.ByFieldIfNonZero(Customer_Email))
        customersByTagIndex = b.AddIndex("by_tag", func(_ *edb.Tx, _ values.Value, r kvo.Record, yield func(string)) {
            for tag := range r.Get(Customer_Tags).Iter() {
                yield(tag)
            }
        })
    })
    CustomerRows = Customers.Rows[Customer]()
)
```

`Customers` is a `*edb.Table[uint64]`: it reads and writes rows as records. `CustomerRows` reads and writes the same rows as `*Customer` structs. Both accept the same keys and indexes.

An index callback receives the row as a record and yields index keys. One row can yield several keys, or none. That covers tag indexes, filtered indexes and compound keys (yield a struct). EDB updates index entries when a row is saved or deleted.

- [`edbindexing`](edbindexing/indexing.go) has callbacks for common cases: `ByField`, `ByFieldIfNonZero`, `ByTimeFieldIfNonZero`, `ByScalarList`.
- The callback must not keep the record or the primary key after it returns.
- A nil callback leaves the index to one table-wide callback set with `b.SetIndexer`.
- A new index on a table that already has rows is not filled from those rows. Pass `edb.IndexInitialFillModeBlocking` to `AddIndex` to fill it when the database opens, or call `tx.Reindex(table, index)`.
- An index that is no longer declared is deleted when the database opens.

### Open a database

```go
db := must(edb.Open("customers.db", DBSchema, edb.Options{}))
defer db.Close()
```

Open the database once at startup. Pass `edb.InMemory` as the path for an in-memory database, for example in tests. `Options.IsTesting` turns off fsync and turns on extra consistency checks.

### Transactions

Every operation needs a transaction. `db.Tx` runs a callback in a write transaction (`true`) or a read transaction (`false`):

```go
ensure(db.Tx(edb.TxMetadata{Kind: "example:seed"}, true, func(tx *edb.Tx) error {
    CustomerRows.Put(tx, &Customer{
        ID: 101, FirstName: "Alice & Bob", Email: "alice@example.com",
        Tags: []string{"vip", "newsletter"}, PointsEarned: 1250, PointsRedeemed: 250,
    })
    return nil
}))
```

- An error returned from a write callback rolls back its writes. `db.Tx` returns that error, or the commit error.
- A panic in a write callback rolls back too; `db.Tx` returns it as an error.
- EDB can run a write callback more than once, because bbolt batches concurrent writers. Send email and make other outside calls after `db.Tx` returns.
- `TxMetadata` labels the transaction with a `Kind` and a `Tenant`. `Options.ObserveTransaction` receives the labels and the duration of every write transaction. The zero value is valid.

`db.Read(func(tx *edb.Tx))` and `db.Write(metadata, func(tx *edb.Tx))` are the forms without an error result. `db.Write` panics if the commit fails.

Table methods accept a `*edb.Tx` or any value with a `DBTx() *edb.Tx` method, so a request context that carries the transaction works as well.

### Write and read rows

```go
CustomerRows.Put(tx, &Customer{ID: 102, FirstName: "Maria", Email: "maria@example.com"})

customer := CustomerRows.Get(tx, 101) // *Customer, or nil
id, byEmail := CustomerRows.Lookup(tx, customersByEmailIndex, "alice@example.com")
found := CustomerRows.Exists(tx, 103)
deleted := CustomerRows.Delete(tx, 103)
```

- `Put` inserts the row or replaces the row with the same key. It reports whether stored data changed.
- `Get` and `Lookup` return a struct that you own, or `nil`.
- `Lookup` returns the primary key and the first row for an index key. Indexes are not unique; use a scan to visit every match. `LookupKey` returns the primary key without reading the row.
- These methods panic on storage errors. `TryGet` and `TryLookup` return the error, and the row's `ValueMeta` (schema version and modification count).

### Scan

A scan is a loop over a table or an index. This one sums the points of every customer with a tag:

```go
func balanceFromStructs(tx *edb.Tx, tag string) int64 {
    var total int64
    for customer := range CustomerRows.ExactIndexScan(tx, customersByTagIndex, tag).Rows() {
        total += customer.PointsEarned - customer.PointsRedeemed
    }
    return total
}
```

| Scan | By primary key | By index |
| --- | --- | --- |
| Everything | `Scan(tx)` | `IndexScan(tx, idx)` |
| One key | `Exact(tx, key)` | `ExactIndexScan(tx, idx, key)` |
| `lower` through `upper`, inclusive | `Range(tx, lower, upper)` | `RangeIndexScan(tx, idx, lower, upper)` |
| `>= key`, `> key` | `From`, `After` | `IndexScanFrom`, `IndexScanAfter` |
| `<= key`, `< key` | `Through`, `Before` | `IndexScanThrough`, `IndexScanBefore` |
| First components of a composite key | `Prefix(tx, key, n)` | `PrefixIndexScan(tx, idx, key, n)` |

Add `.Reversed()` for descending order. Then choose what to iterate:

```go
for id, customer := range CustomerRows.ExactIndexScan(tx, customersByTagIndex, "vip").Reversed().Entries() {
    fmt.Println(id, customer.Email)
}
ids := slices.Collect(CustomerRows.Scan(tx).Keys())
```

- `Rows()` yields rows, `Entries()` yields primary keys with rows, `Keys()` yields primary keys without reading rows.
- A scan value describes a query. Each `range` opens a new cursor in the same transaction.
- `Prefix` counts key components. It does not match string prefixes.
- Do not save or delete rows while you scan an index that those writes change. Collect the keys first, then write.

`scan.Raw()` returns a cursor with `Next()`, for loops that need the encoded key (`RawKey()`) or the row's metadata (`Meta()`).

When the index is known only at run time, use `Table.ScanIndexDef`, `TryLookupIndexDef` and `LookupKeyIndexDef` with an `*edb.IndexDef`. The lookups take the key as a `reflect.Value` of type `IndexDef.KeyType()`.

For a join, call `Get` on another table inside the loop. For reads too large for one transaction, `edb.ReadChunks` opens a new read transaction per chunk, and `scan.Resume(bookmark).Chunk(n)` continues a scan in a later transaction. `scan.KeyCursor()` supports `Union` and `Intersect` over primary keys before any row is read. See [scans](_docs/SCANS.md).

### Read fields without decoding a row

`CustomerRows` decodes every field of every row it returns. `Customers` returns a record instead: a handle to the stored bytes that reads only the properties you ask for.

```go
func PointBalance(r kvo.Record) int64 {
    return r.Get(Customer_PointsEarned) - r.Get(Customer_PointsRedeemed)
}

func balanceFromRecords(tx *edb.Tx, tag string) int64 {
    var total int64
    for customer := range Customers.ExactIndexScan(tx, customersByTagIndex, tag).Records() {
        total += PointBalance(customer)
    }
    return total
}
```

`Customers` has the same reads and scans as `CustomerRows`. `Get` and `Lookup` return a `kvo.Record`; check `r.Missing()` instead of `nil`. Scans yield `Records()`, `Entries()` and `Keys()`. A record read works on every storage format.

### Edit a row in a write transaction

```go
func redeem(db *edb.DB, id uint64, points int64) error {
    return db.Tx(edb.TxMetadata{}, true, func(tx *edb.Tx) error {
        edit := Customers.Edit(tx, id)
        if edit == nil {
            return fmt.Errorf("customer %d not found", id)
        }
        balance := edit.Get(Customer_PointsEarned) - edit.Get(Customer_PointsRedeemed)
        if points <= 0 || points > balance {
            return fmt.Errorf("cannot redeem %d points from a balance of %d", points, balance)
        }
        edit.Set(Customer_PointsRedeemed, edit.Get(Customer_PointsRedeemed)+points)
        Customers.Save(tx, edit)
        return nil
    })
}
```

- `Edit` opens a private copy of the row, or returns `nil`. `New` prepares an insert under a key. `EditOrCreate` does one or the other.
- `Save` writes the edit and updates the indexes. It reports whether stored data changed. It panics if the row was written again after the edit was opened; `TrySave` returns that error.
- An edit changes only the properties you set. Fields of a MessagePack row that the model does not list stay as they are.
- `Customers.Put(tx, key, record)` replaces a whole row. `PutChecked` replaces it only if its `ValueMeta` still matches the one from `TryGet`.
- `Customers.Delete(tx, key)` deletes a row.

### Keys and lifetimes of records

A record does not hold its primary key, unless the model declares a primary key property. Keep the key you passed to `Get`, take it from `Lookup`, or iterate `Entries()`:

```go
for id, customer := range Customers.Scan(tx).Entries() {
    fmt.Println(id, PointBalance(customer))
}
```

A record borrows memory from its transaction. So do the strings and lists you read from it. Do not use them after the transaction ends. To keep a record longer, copy it first:

```go
var saved kvo.Record
db.Read(func(tx *edb.Tx) {
    saved = Customers.Get(tx, 101).Own()
})
fmt.Println(saved.Get(Customer_FirstName))
```

- `Own()` copies the stored bytes without decoding them. `Clone()` makes a deep copy that shares nothing with the original.
- Rows from `CustomerRows` and keys from `Keys()` and `Entries()` are ordinary Go values. You own them.
- To see the current state in a later transaction, keep the key and read the row again.

The [KVO access guide](https://github.com/andreyvit/evm/blob/main/kvo/_docs/ACCESS.md) covers lists, maps, nested records and the cost of each way to read a record.

### Composite keys

A struct key is stored as a tuple of its fields, in order:

```go
type StatsKey struct {
    CustomerID uint64
    Day        string // YYYY-MM-DD sorts by date
}

for key := range stats.Prefix(tx, StatsKey{CustomerID: 101}, 1).Keys() {
    fmt.Println(key.Day)
}
```

`stats` is a table declared with `edb.TableBuilder[StatsKey]`. The [join example](examples/loyalty/joins_test.go) declares it and joins it with customers.

### Single values

A map holds named values that are not rows, such as settings or a job's position:

```go
var (
    globals       = edb.AddKVMap(DBSchema, "globals")
    lastImportKey = edb.AddSingletonKey[ImportState](globals, "last_import")
)

var state ImportState
found := edb.SGet(tx, lastImportKey, &state)
state.Count++
edb.SPut(tx, lastImportKey, &state)
```

Values are encoded as MessagePack. Table and map names share one namespace.

### Change notifications

`tx.OnChange` calls a handler after each insert, update and delete in that transaction, with the old and new row as records or structs. Use it to keep caches and derived data current. See [change notifications](_docs/RECORD-API.md#change-notifications).

## Storage formats and migrations

### Storage formats

| Format | Use |
| --- | --- |
| `Compact2` | Default for tables. Smaller rows. |
| `Fast2` | Selected with `SetStorageFormat(edb.Fast2)`. Fields are indexed for direct reads. |
| `MsgPack` | Selected with `SetStorageFormat(edb.MsgPack)`. Legacy format; required for partial models. |
| `Fast1` | Only for tables declared with `edb.DefineKVTable`, a separate older API. |

The format of a row does not limit how you read it. Struct reads, record reads and index callbacks work on `MsgPack`, `Fast2` and `Compact2` rows, and one table can hold rows in more than one format. The [KVO documentation](https://github.com/andreyvit/evm/blob/main/kvo/README.md) describes the encodings.

`SetStorageFormat` applies to **new keys**. A row that is already stored keeps its format when it is updated. Complete models always bind the Go struct at startup, so a binary configured with `MsgPack` can already read and update `Fast2` and `Compact2` rows written by newer binaries. To move a table from `MsgPack` to `Fast2` or `Compact2`:

1. Deploy a complete model with `b.SetStorageFormat(edb.MsgPack)`. Every running binary can now read `Fast2` and `Compact2` rows, while none writes them yet.
2. Switch to `b.SetStorageFormat(edb.Fast2)` (or omit `SetStorageFormat` for the `Compact2` default). New keys use the new format.
3. Convert the existing rows in write transactions:

```go
db.Write(edb.TxMetadata{Kind: "maintenance:upgrade_customers"}, func(tx *edb.Tx) {
    for _, id := range ids {
        tx.UpgradeRecord(Customers, id)
    }
})
```

`UpgradeRecord` returns `false` if the row is missing or already converted. It keeps the row's modification count and sends no change notification. It panics if the row does not survive the conversion unchanged, if the index entries would differ, or if the row is not at the table's schema version; `TryUpgradeRecord` returns the error. Convert in batches; do not hold one long write transaction.

### Schema versions

Every row stores the schema version it was written with. A table starts at version 1. To change the meaning of stored data, raise the version and add a migrator:

```go
// Inside the DefineTable callback:
b.SetSchemaVersion(2)
b.AddMigrator(2, func(tx *edb.Tx, key uint64, customer *kvo.Editor) {
    customer.Set(Customer_FirstName, strings.TrimSpace(customer.Get(Customer_FirstName)))
})
```

- A migrator runs when a row with a version below its target is loaded. Migrators run in the order they were added.
- A read migrates the row in memory only. A save or a reindex stores the migrated row with the new version.
- A migrator must not change the primary key or keep the editor.
- Keep old properties declared while a migrator reads them.

Adding a field needs no migration: an absent field reads as its zero value.

[Storage compatibility](_docs/STORAGE-COMPATIBILITY.md) lists what must stay stable when you move or rename Go types.

## Go as a query language

A query, a report or a business rule over EDB tables is a Go function. [EVM](https://github.com/andreyvit/evm) compiles Go source at run time and runs it inside your process. With it, an application can accept such functions as scripts, for example from an admin console or a plugin, without a new build.

The application decides what a script can reach. EDB supplies three pieces:

- **Rows.** A record from `Get` or from a scan is the value EVM passes to a script. A script reads `customer.points_earned` on the stored row, inside the transaction that produced it. `evm.ModelPackage` turns the models of your tables into the package that scripts import.
- **Transactions and scans.** `edb.TransactionBindingSource` holds the Go declarations of `Tx`, `TxMetadata`, `ValueMeta`, `RawRange` and the table and index definitions; `edb.BindingSource` holds `ValueMeta` alone. Pass one to `evmbind.New` and select the types, methods and functions that scripts get. In a script, `tx.KVGetRaw` lends the stored bytes for reads. A write or escape copies the backing once for all aliases. Go callers borrow read-only bytes until the next write or transaction end. Use `bytes.Clone` to modify or retain them.
- **Struct rows.** `TableBuilder.SetNativeSchema` takes the application's `evmbind` schema. Struct rows of that table then use the same field access and type identity as the application's other bindings.

The [loyalty example](examples/loyalty/main.go) compiles a bonus rule and an HTML template and runs both on a stored customer. The [evm documentation](https://github.com/andreyvit/evm/blob/main/README.md) covers the language subset, host bindings and execution limits.

## Technical details

### Buckets

Each table has a bbolt bucket with nested buckets: `tablename/data` for rows and `tablename/i_<indexname>` for each index. A map has one bucket.

`db.Bolt()` and `tx.BoltTx()` return the bbolt database and transaction. Both return `nil` for the in-memory database.

### Key encoding

A key is a tuple of components. Integers take 8 bytes, big-endian; strings are stored as their bytes. The encoded key is all components joined, then the length of every component except the last, then the number of components. The lengths and the count are variable-length integers written in reverse, so they are read from the end. A single-component key has one byte of overhead.

An index entry's key is the index key with the encoded primary key added as the last component. Its value is empty.

### Value encoding

A stored row is a header, the row data and the row's index keys.

The header is five unsigned varints: flags, schema version, modification count, data size, index size. The flags tell MessagePack rows from Fast2 and Compact2 rows.

The index keys list every entry the row added to an index: the count, then for each entry the index ordinal, the key length and the key bytes. EDB uses the list to delete the old entries when the row changes, even if the index callback has changed since.

### Table states

Each table has a state document under the `_state` key of its bucket. It assigns every index an ordinal, a positive integer that is never reused, and records which indexes are filled.

## Performance

Count the work of a whole operation: the rows it visits, the fields it reads, whether it decodes rows, and what it keeps after the transaction.

- A record read of a scalar field allocates nothing per row once the transaction and the cursor are open. A struct read allocates the struct and its fields.
- `Keys()` reads no row data. String and composite keys allocate one value per key.
- Opening a transaction or a cursor, migrating a row, `Own()`, `Clone()`, edits and saves allocate.
- Measure the complete request with `-benchmem`.

| Measurement | Report |
| --- | --- |
| Table scans, joins and key types | [Typed rows and records](_docs/RECORD-API.md#measurements) |
| Chunked scans and key set operations | [Scans](_docs/SCANS.md#measurements) |
| Reads, inserts, edits and reindexing per format | [Encoded record reads and writes](_docs/BENCH-RECORD-PATHS.md) |
| Index callbacks | [Index callbacks](_docs/BENCH-INDEXERS.md) |
| Table and index handles | [Typed handles](_docs/BENCH-TYPED-HANDLES.md) |

## Documentation

- [Typed rows and records](_docs/RECORD-API.md): every table operation, edits, change notifications.
- [Scans](_docs/SCANS.md): chunks, bookmarks, key cursors, updating rows found by an index.
- [Storage compatibility](_docs/STORAGE-COMPATIBILITY.md): what is stored, and what to check before a release.
- [Loyalty example](examples/loyalty): tables, indexes, scans, joins and edits, with tests.
- [Package reference](https://pkg.go.dev/github.com/andreyvit/edb).
- [KVO](https://github.com/andreyvit/evm/blob/main/kvo/README.md): models, properties and records.

[`research/`](research) holds past experiments and audits. It does not describe the current API.

## Development

```sh
go test ./...             # bbolt
go test -short ./...      # in-memory backend
go test ./examples/loyalty
```

Run both suites after a change to storage or scans. Run `gofmt`. Tests live next to the code they cover. [`AGENTS.md`](AGENTS.md) describes the layout and conventions.

Auto-testing via [modd](https://github.com/cortesi/modd) (`go install github.com/cortesi/modd/cmd/modd@latest`):

```sh
modd
```

Bug reports and benchmarks that reproduce are welcome.

## License

Copyright (c) 2023 Andrey Tarantsov. Published under the [Zero-Clause BSD license](LICENSE).
