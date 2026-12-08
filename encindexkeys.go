package edb

import (
	"bytes"
	"encoding/binary"
)

func appendIndexKeys(buf []byte, rows []IndexRow) []byte {
	var total = binary.MaxVarintLen32 + len(rows)*(binary.MaxVarintLen32+binary.MaxVarintLen32)
	for _, row := range rows {
		total += len(row.KeyRaw)
	}

	w := prealloc(buf, total)
	w.AppendUvarinti(len(rows))
	for _, row := range rows {
		w.AppendUvarint(row.IndexOrd)
		w.AppendVarBytes(row.KeyRaw)
	}
	return w.Trimmed()
}

func decodeIndexKeys(data []byte, f func(ord uint64, key []byte)) {
	ensure(tryDecodeIndexKeys(data, f))
}

func tryDecodeIndexKeys(data []byte, f func(ord uint64, key []byte)) error {
	d := makeByteDecoder(data)
	n, err := d.Uvarinti()
	if err != nil {
		return err
	}
	for range n {
		ord, err := d.Uvarint()
		if err != nil {
			return err
		}
		key, err := d.VarBytes()
		if err != nil {
			return err
		}
		if f != nil {
			f(ord, key)
		}
	}
	if len(d.Buf) != 0 {
		return dataErrf(data, d.Off(), nil, "trailing bytes after index keys")
	}
	return nil
}

type indexDiffer struct {
	newRows indexRows
}

func (d *indexDiffer) checkOldKey(oldOrd uint64, oldKey []byte) bool {
	// Look for a new row that's >= old row.
	for len(d.newRows) > 0 {
		newOrd := d.newRows[0].IndexOrd
		if oldOrd < newOrd {
			return false
		} else if oldOrd == newOrd {
			c := bytes.Compare(oldKey, d.newRows[0].KeyRaw)
			if c < 0 {
				return false
			} else if c == 0 {
				return true // found exact match
			}
		}
		d.newRows = d.newRows[1:] // shift to next new row and compare again
	}
	return false // no more new rows, so remaining old rows have been deleted
}

func findRemovedIndexKeys(oldData []byte, newRows indexRows, removed func(ord uint64, key []byte)) {
	d := indexDiffer{newRows}
	decodeIndexKeys(oldData, func(ord uint64, key []byte) {
		if !d.checkOldKey(ord, key) {
			removed(ord, key)
		}
	})
}

func prepareToDeleteIndexEntries(tx *Tx, ts *tableState) func(ord uint64, key []byte) {
	return prepareToDeleteIndexEntriesForRow(tx, ts, nil)
}

func prepareToDeleteIndexEntriesForRow(tx *Tx, ts *tableState, rowKey []byte) func(ord uint64, key []byte) {
	var idxOrd uint64
	var idx *IndexDef
	var idxBuck storageBucket

	return func(ord uint64, key []byte) {
		if idxOrd != ord {
			idxOrd = ord
			idx = ts.indexByOrdinal(ord)
			if idx != nil {
				idxBuck = tx.stx.Bucket(ts.table.name, idx.buck)
			} else {
				idxBuck = nil
			}
		}
		if idxBuck == nil {
			return
		}
		if rowKey != nil && idx.isUnique {
			// A different row can now own this key, even if it is still in our tail.
			var scratch [1][]byte
			owner, err := decodeTupleInto(scratch[:0], idxBuck.Get(key))
			if err == nil && len(owner) == 1 && !bytes.Equal(owner[0], rowKey) {
				return
			}
		}
		ensure(idxBuck.Delete(key))
	}
}
