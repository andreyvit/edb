package edb

// KVGetRawView returns read-only storage valid within the current transaction,
// until the next write. Copy the bytes before changing or retaining them.
//
//evm:borrow-bytes edb.tx
func (tx *Tx) KVGetRawView(tbl *KVTable, key []byte) []byte {
	if tx == nil {
		panic("nil tx")
	}
	dataBuck := nonNil(tx.stx.Bucket(tbl.name, ""))
	raw := dataBuck.Get(key)
	return raw[:len(raw):len(raw)]
}
