package edb

import (
	"log/slog"

	"github.com/andreyvit/evm/kvo/codec/fast1"
)

// KVGet returns a read-only snapshot valid until the next write or transaction end.
func (tx *Tx) KVGet(tbl *KVTable, key []byte) fast1.ImmutableMap {
	raw := tx.KVGetRaw(tbl, key)
	if raw == nil {
		return fast1.ImmutableMap{}
	}
	return tbl.decodeValue(raw)
}

// KVGetRaw returns read-only storage valid until the next write or transaction end.
// Clone the bytes before modifying them or keeping them longer.
//
//evm:borrow-bytes edb.tx KVGetRawView
func (tx *Tx) KVGetRaw(tbl *KVTable, key []byte) []byte {
	return tx.KVGetRawView(tbl, key)
}

func (tx *Tx) KVPut(tbl *KVTable, key []byte, value fast1.Packable) {
	var data fast1.ImmutableRecordData
	if value != nil {
		data = value.Pack()
	}
	if data == nil {
		tx.KVPutRaw(tbl, key, nil)
	} else {
		tx.KVPutRaw(tbl, key, data.Bytes())
	}
}

func (tx *Tx) KVPutRaw(tbl *KVTable, key, value []byte) {
	if tx == nil {
		panic("nil tx")
	}
	tx.checkLocalWrite(ReplicationObject{KVTable: tbl})
	dataBuck := nonNil(tx.stx.Bucket(tbl.name, ""))
	complete := false
	defer tx.guardReplicationMutation(&complete)
	obj := ReplicationObject{KVTable: tbl}
	opt := tx.captureOptions(obj)
	var oldValue []byte
	if opt != nil || len(tbl.indices) > 0 {
		oldValue = dataBuck.Get(key)
	}
	tx.markWritten()
	if len(tbl.indices) > 0 {
		for _, idx := range tbl.indices {
			var oldEntries, newEntries [][]byte
			if oldValue != nil {
				oldEntries = idx.entries(key, oldValue)
			}
			if value != nil {
				newEntries = idx.entries(key, value)
			}

			var idxBuck storageBucket
			for _, ik := range oldEntries {
				if !containsBytes(newEntries, ik) {
					if idxBuck == nil {
						idxBuck = nonNil(tx.stx.Bucket(idx.idxBuck, ""))
					}
					ensure(idxBuck.Delete(ik))
				}
			}
			for _, ik := range newEntries {
				if !containsBytes(oldEntries, ik) {
					if idxBuck == nil {
						idxBuck = nonNil(tx.stx.Bucket(idx.idxBuck, ""))
					}
					ensure(idxBuck.Put(ik, emptyIndexValue))
				}
			}
		}
	}
	if value == nil {
		err := dataBuck.Delete(key)
		if err != nil {
			panic(kvtableErrf(tbl, nil, key, err, "KVDelete"))
		}
	} else {
		err := dataBuck.Put(key, value)
		if err != nil {
			panic(kvtableErrf(tbl, nil, key, err, "KVPut"))
		}
	}
	if opt != nil {
		op := ReplicationPut
		if value == nil {
			op = ReplicationDelete
		}
		tx.stageReplicationChange(opt, obj, op, key, rawReplicationValue(oldValue), rawReplicationValue(value))
	}
	complete = true
}

func (tx *Tx) KVTableScan(tbl *KVTable, rang RawRange) *KVCursor {
	if tx == nil {
		panic("nil tx")
	}
	dataBuck := nonNil(tx.stx.Bucket(tbl.name, ""))
	logger := tx.logger
	if logger == nil {
		logger = slog.Default()
	}
	if debugLogRawScans {
		logger = logger.With("tbl", tbl.Name())
	}
	return &KVCursor{tbl, (*kvTableCursorImpl)(rang.newCursor(dataBuck.Cursor(), logger))}
}

func (tx *Tx) KVIndexScan(idx *KVIndex, rang RawRange) *KVCursor {
	if tx == nil {
		panic("nil tx")
	}
	dataBuck := nonNil(tx.stx.Bucket(idx.table.name, ""))
	idxBuck := nonNil(tx.stx.Bucket(idx.idxBuck, ""))
	logger := tx.logger
	if logger == nil {
		logger = slog.Default()
	}
	if debugLogRawScans {
		logger = logger.With("tbl", idx.table.Name(), "idx", idx.ShortName())
	}
	return &KVCursor{idx.table, &kvIndexCursorImpl{
		idxCur: RawRangeCursor{
			rang:   rang,
			bcur:   idxBuck.Cursor(),
			logger: logger,
		},
		idx:      idx,
		dataBuck: dataBuck,
	}}
}

type KVCursor struct {
	tbl  *KVTable
	impl kvCursorImpl
}

func (c *KVCursor) Next() bool { return c.impl.Next() }

// RawIndexKey returns the read-only index key, or nil for a table scan.
//
//evm:borrow-bytes edb.tx
func (c *KVCursor) RawIndexKey() []byte { return c.impl.RawIndexKey() }

// RawKey returns the read-only primary key.
//
//evm:borrow-bytes edb.tx
func (c *KVCursor) RawKey() []byte { return c.impl.RawTableKey() }

// RawValue returns the read-only stored value.
//
//evm:borrow-bytes edb.tx
func (c *KVCursor) RawValue() []byte { return c.impl.RawTableValue() }

func (c *KVCursor) Object() fast1.ImmutableMap {
	return c.tbl.decodeValue(c.impl.RawTableValue())
}

//evm:borrow-yield-bytes edb.tx
func (c *KVCursor) Objects() func(yield func(k []byte, o fast1.ImmutableMap) bool) {
	return func(yield func(k []byte, o fast1.ImmutableMap) bool) {
		for c.Next() {
			if !yield(c.RawKey(), c.Object()) {
				break
			}
		}
	}
}

//evm:borrow-yield-bytes edb.tx
func (c *KVCursor) RawValues() func(yield func(k, v []byte) bool) {
	return func(yield func(k, v []byte) bool) {
		for c.Next() {
			if !yield(c.RawKey(), c.RawValue()) {
				break
			}
		}
	}
}

//evm:borrow-yield-bytes edb.tx
func (c *KVCursor) Keys() func(yield func(k []byte) bool) {
	return func(yield func(k []byte) bool) {
		for c.Next() {
			if !yield(c.RawKey()) {
				break
			}
		}
	}
}

//evm:borrow-yield-bytes edb.tx
func (c *KVCursor) IndexKeys() func(yield func(k []byte) bool) {
	return func(yield func(k []byte) bool) {
		for c.Next() {
			if !yield(c.RawIndexKey()) {
				break
			}
		}
	}
}

type kvCursorImpl interface {
	Next() bool
	RawIndexKey() []byte
	RawTableKey() []byte
	RawTableValue() []byte
}

type kvTableCursorImpl RawRangeCursor

func (ci *kvTableCursorImpl) Next() bool            { return (*RawRangeCursor)(ci).Next() }
func (ci *kvTableCursorImpl) RawIndexKey() []byte   { return nil }
func (ci *kvTableCursorImpl) RawTableKey() []byte   { return ci.k }
func (ci *kvTableCursorImpl) RawTableValue() []byte { return ci.v }

type kvIndexCursorImpl struct {
	idxCur   RawRangeCursor
	idx      *KVIndex
	dataBuck storageBucket
}

func (ci *kvIndexCursorImpl) Next() bool          { return ci.idxCur.Next() }
func (ci *kvIndexCursorImpl) RawIndexKey() []byte { return ci.idxCur.k }
func (ci *kvIndexCursorImpl) RawTableKey() []byte {
	return ci.idx.indexKeyToPrimaryKey(ci.idxCur.k)
}
func (ci *kvIndexCursorImpl) RawTableValue() []byte {
	k := ci.RawTableKey()
	if k == nil {
		return nil
	}
	return ci.dataBuck.Get(k)
}
