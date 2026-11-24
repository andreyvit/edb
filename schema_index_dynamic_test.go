package edb

import (
	"fmt"
	"reflect"
	"slices"
	"testing"
)

func TestDynamicIndexParity(t *testing.T) {
	for _, format := range []StorageFormat{MessagePack, Fast2, Compact2} {
		t.Run(format.String(), func(t *testing.T) {
			t.Run("named primary key", func(t *testing.T) { testDynamicIndexParity(t, format, ID(1), ID(2), ID(3)) })
			t.Run("composite primary key", func(t *testing.T) { testDynamicIndexParity(t, format, AB{1, 1}, AB{1, 2}, AB{2, 3}) })
		})
	}
}

func testDynamicIndexParity[Key comparable](t *testing.T, format StorageFormat, first, second, third Key) {
	db, rows, uniqueDef, groupDef := typedTestTable[Key](t, format)
	table := rows.Records()
	unique, group := &Index[string]{uniqueDef}, &Index[string]{groupDef}
	db.Write(TxMetadata{}, func(tx *Tx) {
		rows.Put(tx, &typedTestRow[Key]{first, "alice", "vip"})
		rows.Put(tx, &typedTestRow[Key]{second, "bob", "vip"})
		rows.Put(tx, &typedTestRow[Key]{third, "charlie", "standard"})
	})
	db.Read(TxMetadata{}, func(tx *Tx) {
		for _, idx := range []*Index[string]{unique, group} {
			if idx.IndexDef().KeyType() != reflect.TypeFor[string]() {
				t.Fatal("index key type")
			}
			for _, key := range []string{"alice", "bob", "vip", "standard", "missing"} {
				pk, record, meta, err := table.TryLookup(tx, idx, key)
				dpk, dr, dm, de := table.TryLookupIndexDef(tx, idx.IndexDef(), reflect.ValueOf(key))
				if pk != dpk || !reflect.DeepEqual(meta, dm) || fmt.Sprint(err) != fmt.Sprint(de) || record.Missing() != dr.Missing() {
					t.Fatal("lookup differs", key)
				}
				if !record.Missing() && record.GetValue(1).AsString() != dr.GetValue(1).AsString() {
					t.Fatal("record differs")
				}
				pk, ok := table.LookupKey(tx, idx, key)
				dpk, dok := table.LookupKeyIndexDef(tx, idx.IndexDef(), reflect.ValueOf(key))
				if pk != dpk || ok != dok {
					t.Fatal("key lookup differs")
				}
			}
			cases := []struct {
				opt  ScanOptions
				scan RecordScan[Key]
			}{
				{FullScan(), table.IndexScan(tx, idx)},
				{ExactScan("vip"), table.ExactIndexScan(tx, idx, "vip")},
				{RangeScan("alice", "vip", true, true), table.RangeIndexScan(tx, idx, "alice", "vip")},
				{LowerBoundScan("standard", true), table.IndexScanFrom(tx, idx, "standard")},
				{LowerBoundScan("standard", false), table.IndexScanAfter(tx, idx, "standard")},
				{UpperBoundScan("standard", true), table.IndexScanThrough(tx, idx, "standard")},
				{UpperBoundScan("standard", false), table.IndexScanBefore(tx, idx, "standard")},
				{ExactScan("vip").Prefix(1), table.PrefixIndexScan(tx, idx, "vip", 1)},
			}
			for _, tc := range cases {
				for _, reverse := range []bool{false, true} {
					opt, typed := tc.opt, tc.scan
					if reverse {
						opt, typed = opt.Reversed(), typed.Reversed()
					}
					dynamic := table.ScanIndexDef(tx, idx.IndexDef(), opt)
					if !slices.Equal(slices.Collect(typed.Keys()), slices.Collect(dynamic.Keys())) {
						t.Fatal("scan differs", opt)
					}
					cursor := dynamic.Raw()
					if cursor.Next() {
						bookmark := cursor.Bookmark()
						resumed := table.ScanIndexDef(tx, idx.IndexDef(), opt.Resume(bookmark))
						if !slices.Equal(slices.Collect(typed.Resume(bookmark).Keys()), slices.Collect(resumed.Keys())) {
							t.Fatal("resume differs")
						}
					}
				}
			}
		}
		for _, call := range []func(){
			func() { table.ScanIndexDef(tx, usersByName, FullScan()) },
			func() { table.TryLookupIndexDef(tx, usersByName, reflect.ValueOf("alice")) },
			func() { table.LookupKeyIndexDef(tx, usersByName, reflect.ValueOf("alice")) },
			func() { table.TryLookupIndexDef(tx, uniqueDef, reflect.ValueOf(42)) },
			func() { table.LookupKeyIndexDef(tx, uniqueDef, reflect.ValueOf(42)) },
		} {
			assertPanics(t, call)
		}
	})
	db.Write(TxMetadata{}, func(tx *Tx) {
		if err := table.tableDef.dataBucketIn(tx).Delete(table.tableDef.EncodeKey(first)); err != nil {
			t.Fatal(err)
		}
	})
	db.Read(TxMetadata{}, func(tx *Tx) {
		for _, strict := range []bool{false, true} {
			db.strict = strict
			for _, entry := range []struct {
				index *Index[string]
				key   string
			}{{unique, "alice"}, {group, "vip"}} {
				idx, key := entry.index, entry.key
				pk, r, meta, err := table.TryLookup(tx, idx, key)
				dpk, dr, dm, de := table.TryLookupIndexDef(tx, idx.IndexDef(), reflect.ValueOf(key))
				if pk != dpk || !r.Missing() || !dr.Missing() || !reflect.DeepEqual(meta, dm) || fmt.Sprint(err) != fmt.Sprint(de) || (de != nil) != strict {
					t.Fatal("dangling index behavior differs", err, de)
				}
				foundKey, ok := table.LookupKeyIndexDef(tx, idx.IndexDef(), reflect.ValueOf(key))
				if foundKey != first || !ok {
					t.Fatal("key-only lookup read the missing record")
				}
			}
		}
	})

}
