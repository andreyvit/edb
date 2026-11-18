/*
Package edb implements a document database on top of a key-value store
(bbolt, or an in-memory store for tests).

We implement:

1. Tables, collections of rows. A row is a Go struct; its first field is the
primary key. A table can also read and edit a stored row as a record, one field
at a time, without decoding the row.

2. Indices, allowing quick lookup of table rows by custom values.

3. Maps, exposing raw key-value buckets with string keys and untyped values.

4. Singleton Keys, allowing to store a typed value for a given key within a map
(say, a “config” value in a “globals” map).

Every operation runs inside a transaction: see [DB.Tx], [DB.Read] and
[DB.Write]. Tables are declared with [DefineTable].

# Technical Details

**Buckets.**
We rely on scoped namespaces for keys called buckets. Bolt supports them natively.
A flat database could simulate buckets via key prefixes.
We use nested buckets in Bolt (tablename/data and tablename/i_indexname),
but only for convenience; flat buckets are fine.

**Index ordinals.**
We assign a unique positive integer ordinal to each index. These values are never
reused, even if an index is removed.

**Table states.**
We store a meta document per table, called “table state”. This document holds
the information about which indexes are defined for the table, and assigns
an ordinal to each one.

## Binary encoding

**Key encoding**.
Keys are encoded using a tuple encoding: all components, then the lengths of
all components except the last, then the number of components.

**Value**: value header, then encoded data, then encoded index key records.

**Value header**:
1. Flags (uvarint).
2. Schema version (uvarint).
3. Modification count (uvarint).
4. Data size (uvarint).
5. Index size (uvarint).

**Value data**: the row encoded as MessagePack, Fast2 or Compact2;
see [StorageFormat]. The flags tell MessagePack rows from Fast2 and Compact2 rows.

**Index key records** (inside a value) record the keys contributed by this row.
If index computation changes in the future, we still need to know which index
keys to delete when updating the row, so we store all index keys. Format:
1. Number of entries (uvarint).
2. For each entry: index ordinal (uvarint), key length (uvarint), key bytes.
*/
package edb
