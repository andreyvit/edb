package edb

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"

	"github.com/andreyvit/evm/kvo"
	"github.com/andreyvit/evm/kvo/codec/msgpack"
	"github.com/andreyvit/evm/kvo/codec/row2"
)

func (tx *Tx) Reindex(tblArg AnyTable, idxArg AnyIndex) {
	var idx *IndexDef
	if idxArg != nil {
		idx = idxArg.IndexDef()
	}
	tbl := tblArg.TableDef()
	previousWrite, previousRaw := tx.internalWrite, tx.rawWrites
	if !tx.allowsRowMigrations() || !tx.db.AllowsLocalWrites() && !tx.internalWrite {
		tx.internalWrite = true
		tx.rawWrites = true
	}
	defer func() {
		tx.internalWrite, tx.rawWrites = previousWrite, previousRaw
	}()
	ts := tx.db.tableState(tbl)
	complete := false
	defer tx.guardReplicationMutation(&complete)
	tx.markWritten()

	tx.reindexing = true
	defer func() {
		tx.reindexing = false
	}()

	for _, is := range ts.indexStates {
		if idx != nil && idx != is.index {
			continue
		}
		err := tx.stx.DeleteBucket(tbl.name, is.index.buck)
		if err != nil && !errors.Is(err, ErrBucketNotFound) {
			panic(err)
		}
		_ = must(tx.stx.CreateBucket(tbl.name, is.index.buck))
	}

	for c := tx.TableScan(tbl, FullScan()); c.Next(); {
		tx.reindexRow(c)
	}

	for _, is := range ts.indexStates {
		if idx == nil || idx == is.index {
			is.Built = true
		}
	}
	ts.save(tx)
	complete = true
}

// TryReindexKey repairs the local index entries for one row in a write
// transaction, preserving its payload, codec, schema version and revision.
// Missing rows return found=false and no error.
// changed reports a repaired index entry or a rewritten stored index tail.
func (tx *Tx) TryReindexKey(tblArg AnyTable, key any) (oldMeta, newMeta ValueMeta, found, changed bool, err error) {
	t := tblArg.TableDef()
	rawKey := t.EncodeKeyVal(t.ensureCorrectKeyType(reflect.ValueOf(key)))
	b := t.dataBucketIn(tx)
	v, ib, found, err := tx.prepareReindexKey(t, rawKey, b.Get(rawKey))
	meta := v.ValueMeta()
	if err != nil || !found {
		return meta, meta, found, false, err
	}
	defer ib.release()
	if !tx.IsWritable() {
		return meta, meta, true, false, fmt.Errorf("reindex requires a write transaction")
	}
	tail := appendIndexKeys(nil, ib.rows)
	tailChanged := !bytes.Equal(tail, v.Index)

	complete := false
	defer tx.guardReplicationMutation(&complete)
	if tailChanged {
		tx.markWritten()
		findRemovedIndexKeys(v.Index, ib.rows, prepareToDeleteIndexEntriesForRow(tx, ib.ts, rawKey))
		ensure(b.Put(rawKey, storedRowWithIndexTail(&v, tail)))
	}
	// The tail can be correct while the index bucket has lost its entries.
	entriesChanged := ib.writeEntries(tx, true)
	complete = true
	return meta, meta, true, tailChanged || entriesChanged, nil
}

// TryValidateReindexKey validates the stored row and computes its index
// entries without writing. Missing rows return found=false and no error.
func (tx *Tx) TryValidateReindexKey(tblArg AnyTable, key any) (meta ValueMeta, found bool, err error) {
	t := tblArg.TableDef()
	rawKey := t.EncodeKeyVal(t.ensureCorrectKeyType(reflect.ValueOf(key)))
	v, ib, found, err := tx.prepareReindexKey(t, rawKey, t.dataBucketIn(tx).Get(rawKey))
	if ib != nil {
		ib.release()
	}
	return v.ValueMeta(), found, err
}

func (tx *Tx) prepareReindexKey(t *TableDef, rawKey, raw []byte) (value, *IndexBuilder, bool, error) {
	if raw == nil {
		return value{}, nil, false, nil
	}
	var v value
	if err := v.decode(raw, false); err != nil {
		return value{}, nil, true, tableErrf(t, nil, rawKey, err, "value envelope")
	}
	if v.Flags == vfKVO {
		if err := t.validatePacked(v.Data); err != nil {
			return v, nil, true, tableErrf(t, nil, rawKey, err, "packed row")
		}
	}
	if err := tryDecodeIndexKeys(v.Index, nil); err != nil {
		return v, nil, true, tableErrf(t, nil, rawKey, err, "index tail")
	}
	// Index the stored contents, including on a database that has pending row migrations.
	previousRaw := tx.rawWrites
	tx.rawWrites = true
	defer func() { tx.rawWrites = previousRaw }()
	ib, err := tx.tryBuildStoredRowIndexes(t, rawKey, &v)
	if err != nil {
		return v, nil, true, tableErrf(t, nil, rawKey, err, "index stored row")
	}
	return v, ib, true, nil
}

// Reuse encoded data and apply schema migrations without decoding a Go struct.
// Verbose logging and codecs without direct access still use native reads.
func (tx *Tx) reindexRow(c *RawTableCursor) {
	if !tx.allowsRowMigrations() {
		tx.reindexStoredRow(c)
		return
	}
	t := c.Table()
	if t.rowType == nil || t.kvoModel != nil && !tx.isVerboseLoggingEnabled() {
		var v value
		decodeTableValue(&v, t, c.RawKey(), c.RawRow(), false)
		if v.Flags == vfKVO || t.directMessagePack() {
			r, native, _, err := tx.recordFromValue(t, c.RawKey(), &v)
			ensure(err)
			if native.IsValid() {
				tx.PutVal(t, native)
				return
			}
			payload := r.MessagePack()
			if payload == nil {
				payload = r.Snapshot().Raw()
				ensure(t.validatePacked(payload))
			} else {
				msgpack.Open(payload)
			}
			tx.putVal(t, t.DecodeKeyVal(c.RawKey()), reflect.Value{}, payload)
			return
		}
	}
	row, _ := c.RowVal()
	tx.PutVal(t, row)
}

// Replace the payload unchanged, computing the index tail with local definitions.
func (tx *Tx) putStoredRow(t *TableDef, key []byte, v *value) {
	b := nonNil(tx.stx.Bucket(t.name, dataBucketName))
	ts := tx.db.tableState(t)
	ib, err := tx.buildStoredRowIndexes(t, key, v)
	if err != nil {
		panic(fmt.Errorf("index stored row: %w", err))
	}
	defer ib.release()
	raw := b.Get(key)
	if raw != nil {
		var old value
		ensure(old.decode(raw, false))
		findRemovedIndexKeys(old.Index, ib.rows, prepareToDeleteIndexEntries(tx, ts))
	}
	ib.writeEntries(tx, raw != nil && !tx.reindexing)
	out := reserveValueHeader(make([]byte, 0, maxValueHeaderSize+len(v.Data)))
	out = append(out, v.Data...)
	off := len(out)
	out = appendIndexKeys(out, ib.rows)
	out = putValueHeader(out, v.Flags, v.SchemaVer, v.ModCount, off)
	ensure(b.Put(key, out))
}
func storedRowWithIndexTail(v *value, tail []byte) []byte {
	out := reserveValueHeader(make([]byte, 0, maxValueHeaderSize+len(v.Data)+len(tail)))
	out = append(out, v.Data...)
	off := len(out)
	out = append(out, tail...)
	return putValueHeader(out, v.Flags, v.SchemaVer, v.ModCount, off)
}

func (tx *Tx) deleteStoredRow(t *TableDef, key []byte) {
	b := nonNil(tx.stx.Bucket(t.name, dataBucketName))
	if raw := b.Get(key); raw != nil {
		var old value
		ensure(old.decode(raw, false))
		decodeIndexKeys(old.Index, prepareToDeleteIndexEntries(tx, tx.db.tableState(t)))
	}
	ensure(b.Delete(key))
}

// Indexers may read opaque fields the top-level packed validation cannot check.
// Keep recovery around index construction, before the caller mutates buckets.
func (tx *Tx) tryBuildStoredRowIndexes(t *TableDef, key []byte, v *value) (ib *IndexBuilder, err error) {
	defer func() {
		if p := recover(); p != nil {
			if cause, ok := p.(error); ok {
				err = cause
			} else {
				err = fmt.Errorf("indexer panic: %v", p)
			}
		}
	}()
	return tx.buildStoredRowIndexes(t, key, v)
}

func (tx *Tx) buildStoredRowIndexes(t *TableDef, key []byte, v *value) (*IndexBuilder, error) {
	ib := makeIndexBuilder(tx.db.tableState(t), key)
	ok := false
	defer func() {
		if !ok {
			ib.release()
		}
	}()
	if t.hasIndexers() {
		var record kvo.Record
		if v.Flags == vfKVO {
			record = t.encodedRecord(row2.Trusted(v.Data))
		} else {
			var err error
			record, _, _, err = tx.recordFromValue(t, key, v)
			if err != nil {
				return nil, err
			}
		}
		t.runIndexers(tx, t.DecodeKeyVal(key), record, ib)
	}
	ib.finalize()
	ok = true
	return ib, nil
}

// Local rebuilds preserve source payload, codec, schema version and revision.
func (tx *Tx) reindexStoredRow(c *RawTableCursor) {
	var v value
	ensure(v.decode(c.RawRow(), false))
	tx.putStoredRow(c.Table(), c.RawKey(), &v)
}
