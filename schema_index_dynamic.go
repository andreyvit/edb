package edb

import (
	"fmt"
	"reflect"

	"github.com/andreyvit/edb/kvo"
)

// ScanIndexDef constructs the native scan when the index-key type is known
// only at runtime. Generic index methods use the same scan representation.
func (t Table[Key]) ScanIndexDef(txh Txish, idx *IndexDef, opt ScanOptions) RecordScan[Key] {
	checkTableIndex(t.tableDef, idx)
	return RecordScan[Key]{typedScan[Key]{tx: txh.DBTx(), table: t.tableDef, index: idx, opt: opt}}
}

// TryLookupIndexDef is TryLookup for a dynamically obtained index and key.
// It preserves the native key type, missing result and strict-index behavior.
func (t Table[Key]) TryLookupIndexDef(txh Txish, idx *IndexDef, key reflect.Value) (Key, kvo.Record, ValueMeta, error) {
	checkTableIndex(t.tableDef, idx)
	var zero Key
	tx := txh.DBTx()
	raw := tx.lookupRawKeyByVal(idx, key)
	if raw == nil {
		return zero, kvo.Record{}, ValueMeta{}, nil
	}
	pk := decodeTypedKey[Key](t.tableDef, raw)
	r, meta, err := tx.tryIndexedRecord(idx, raw)
	return pk, r, meta, err
}

// LookupKeyIndexDef finds a primary key without loading its record.
func (t Table[Key]) LookupKeyIndexDef(txh Txish, idx *IndexDef, key reflect.Value) (Key, bool) {
	checkTableIndex(t.tableDef, idx)
	raw := txh.DBTx().lookupRawKeyByVal(idx, key)
	if raw == nil {
		var zero Key
		return zero, false
	}
	return decodeTypedKey[Key](t.tableDef, raw), true
}

func (tx *Tx) tryIndexedRecord(idx *IndexDef, raw []byte) (kvo.Record, ValueMeta, error) {
	r, meta, err := tx.tryGetRecordByKeyRaw(idx.table, raw)
	if err == nil && r.Missing() && tx.db.strict {
		err = fmt.Errorf("data error in %s: index entry points to missing record %x", idx.FullName(), raw)
	}
	return r, meta, err
}
