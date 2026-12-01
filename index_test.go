package edb

import "testing"

func TestIndexRows_Swap(t *testing.T) {
	a := indexRows{
		{Index: &IndexDef{pos: 1}, KeyRaw: []byte{1}},
		{Index: &IndexDef{pos: 2}, KeyRaw: []byte{2}},
	}
	a.Swap(0, 1)
	if a[0].Index.pos != 2 || a[1].Index.pos != 1 {
		t.Fatalf("Swap did not swap items as expected: %#v", a)
	}
}

type indexPutCounter struct {
	storageTx
	puts map[string]int
}

func (c *indexPutCounter) Bucket(table, sub string) storageBucket {
	b := c.storageTx.Bucket(table, sub)
	if b == nil || sub == dataBucketName {
		return b
	}
	return countedIndexBucket{b, c.puts, sub}
}

type countedIndexBucket struct {
	storageBucket
	puts map[string]int
	name string
}

func (b countedIndexBucket) Put(key, value []byte) error {
	b.puts[b.name]++
	return b.storageBucket.Put(key, value)
}

func TestUpdateWritesOnlyChangedIndexEntries(t *testing.T) {
	db := setup(t, basicSchema)
	row := &Widget{Key: AB{1, 2}, Name: "one"}
	db.Write(TxMetadata{}, func(tx *Tx) { Put(tx, row) })
	for _, tc := range []struct {
		name     string
		wantPuts int
	}{
		{"two", 0}, // Same by_CD key: both names have three letters.
		{"four", 1},
	} {
		db.Write(TxMetadata{}, func(tx *Tx) {
			puts := make(map[string]int)
			tx.stx = &indexPutCounter{tx.stx, puts}
			row.Name = tc.name
			Put(tx, row)
			if puts[widgetsByCD.buck] != tc.wantPuts || puts[widgetsByAB.buck] != 0 {
				t.Errorf("update to %q: index puts %v", tc.name, puts)
			}
		})
	}
	db.Read(TxMetadata{}, func(tx *Tx) {
		isnil(t, Lookup[Widget](tx, widgetsByCD, CD{3, 2}))
		deepEqual(t, Lookup[Widget](tx, widgetsByCD, CD{4, 2}), row)
		deepEqual(t, Lookup[Widget](tx, widgetsByAB, row.Key), row)
	})
}
