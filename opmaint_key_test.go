package edb

import (
	"bytes"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/andreyvit/evm/kvo"
	"github.com/andreyvit/evm/kvo/codec/row2"
	"github.com/andreyvit/evm/values"
)

func TestTryReindexKeyRepairsStoredRowIndexes(t *testing.T) {
	type member struct {
		ID   uint64 `msgpack:"-" kvo:"-"`
		Name string `msgpack:"name" kvo:"name"`
	}
	s := kvo.NewSchema()
	name := kvo.NewStringProp[string](s, 1, "name", kvo.TMachineString)
	model := kvo.NewModel(s, kvo.NewEntityType(s, "member", reflect.TypeFor[member]()), func(b *kvo.ModelBuilder) {
		b.Prop(name)
	})
	for _, tc := range []struct {
		name   string
		model  *kvo.Model
		format StorageFormat
	}{
		{"packed", model, Fast2},
		{"model-less", nil, Compact2},
		{"MessagePack", model, MsgPack},
	} {
		t.Run(tc.name, func(t *testing.T) {
			schema := new(Schema)
			var idx *IndexDef
			relabel := false
			table := DefineTable(schema, "members", tc.model, func(b *TableBuilder[uint64]) {
				b.SetStorageFormat(tc.format)
				b.SetSchemaVersion(2)
				idx = b.AddIndex[string]("name", nil, IndexOptDeprecatedUnique).IndexDef()
				b.SetIndexer(func(key uint64, r kvo.Record, ib *IndexBuilder) {
					label := r.GetAs(name.Code(), row2.Data).AsString()
					if relabel {
						if key == 1 {
							label = "new"
						} else {
							label = "old"
						}
					}
					ib.Add(idx, label)
				})
			})
			tbl := table.TableDef()
			db := setup(t, schema)
			key := uint64(1)
			rawKey := tbl.EncodeKey(key)
			db.Write(TxMetadata{}, func(tx *Tx) {
				for i, label := range []string{"old", "other"} {
					key := uint64(i + 1)
					if tc.model == nil {
						ed := tx.NewRecordEdit(table, key)
						ed.Editor().SetAs([]row2.Step{{Key: name.Code()}}, values.String(label), row2.Data)
						if _, err := tx.TrySaveRecord(ed); err != nil {
							t.Fatal(err)
						}
					} else {
						Put(tx, &member{ID: key, Name: label})
					}
				}
			})
			var before value
			db.Write(TxMetadata{}, func(tx *Tx) {
				data := tbl.dataBucketIn(tx)
				rawBefore := bytes.Clone(data.Get(rawKey))
				if err := before.decode(rawBefore, false); err != nil {
					t.Fatal(err)
				}
				wantFlags := vfKVO
				if tc.format == MsgPack {
					wantFlags = vfDefault
				}
				if before.Flags != wantFlags || before.SchemaVer != 2 || before.ModCount == 0 {
					t.Fatalf("unexpected test row header: %+v", before.ValueMeta())
				}
				if old, next, found, changed, err := tx.TryReindexKey(table, uint64(99)); found || changed || err != nil || old.Exists() || next.Exists() {
					t.Fatalf("missing key = (%+v, %+v, %v, %v, %v)", old, next, found, changed, err)
				}
				assertReindexed(t, tx, table, key, before.ValueMeta(), false)

				// Lose the whole index bucket while keeping the row's valid tail.
				ensure(tx.stx.DeleteBucket(tbl.name, idx.buck))
				index := must(tx.stx.CreateBucket(tbl.name, idx.buck))
				if meta, found, err := tx.TryValidateReindexKey(table, key); !found || err != nil || meta != before.ValueMeta() || tx.LookupKey(idx, "old") != nil {
					t.Fatalf("validation modified a missing index or returned unexpected metadata: %+v %v %v", meta, found, err)
				}
				assertReindexed(t, tx, table, key, before.ValueMeta(), true)
				if got := tx.LookupKey(idx, "old"); got != key {
					t.Fatalf("cleared bucket stayed empty: %v", got)
				}
				if !bytes.Equal(rawBefore, data.Get(rawKey)) {
					t.Fatal("index repair rewrote the stored envelope with an unchanged tail")
				}

				// Repair an existing index key pointing to the wrong row.
				assertReindexed(t, tx, table, uint64(2), before.ValueMeta(), true)
				ensure(index.Put(idx.EncodeKey("old"), bytes.Clone(index.Get(idx.EncodeKey("other")))))
				assertReindexed(t, tx, table, key, before.ValueMeta(), true)
				assertReindexed(t, tx, table, key, before.ValueMeta(), false)
				if got := tx.LookupKey(idx, "old"); got != key {
					t.Fatalf("repaired index points to %v", got)
				}

				// A new index definition moves both rows. Row 2 takes row 1's
				// former unique key before row 1's old tail has been processed.
				relabel = true
				assertReindexed(t, tx, table, uint64(2), before.ValueMeta(), true)
				assertReindexed(t, tx, table, key, before.ValueMeta(), true)
			})
			db.Read(TxMetadata{}, func(tx *Tx) {
				if got := tx.LookupKey(idx, "new"); got != key {
					t.Fatalf("new entry points to %v", got)
				}
				if got := tx.LookupKey(idx, "old"); got != uint64(2) {
					t.Fatalf("removed key owned by another row: %v", got)
				}
				if got := tx.LookupKey(idx, "other"); got != nil {
					t.Fatalf("stale index entry remains: %v", got)
				}
				var after value
				if err := after.decode(tbl.dataBucketIn(tx).Get(rawKey), false); err != nil {
					t.Fatal(err)
				}
				if after.ValueMeta() != before.ValueMeta() || after.Flags != before.Flags || !bytes.Equal(after.Data, before.Data) || bytes.Equal(after.Index, before.Index) {
					t.Fatal("expected only the stored index tail to change")
				}
			})
		})
	}
}

func assertReindexed(t *testing.T, tx *Tx, table AnyTable, key uint64, meta ValueMeta, wantChanged bool) {
	t.Helper()
	if old, next, found, changed, err := tx.TryReindexKey(table, key); !found || changed != wantChanged || err != nil || old != meta || next != meta {
		t.Fatalf("reindex key %d = (%+v, %+v, %v, %v, %v), want metadata %+v and changed=%v", key, old, next, found, changed, err, meta, wantChanged)
	}
}

func TestTryReindexKeyRejectsCorruptPackedRow(t *testing.T) {
	schema := new(Schema)
	var idx *IndexDef
	calls := 0
	table := DefineTable(schema, "members", nil, func(b *TableBuilder[uint64]) {
		idx = b.AddIndex[uint64]("key", nil).IndexDef()
		b.SetIndexer(func(key uint64, r kvo.Record, ib *IndexBuilder) {
			calls++
			ib.Add(idx, key)
		})
	})
	db := setup(t, schema)
	db.Write(TxMetadata{}, func(tx *Tx) {
		const key uint64 = 1
		tbl := table.TableDef()
		if _, err := tx.TrySaveRecord(tx.NewRecordEdit(table, key)); err != nil {
			t.Fatal(err)
		}
		data := tbl.dataBucketIn(tx)
		rawKey := tbl.EncodeKey(key)
		var stored value
		if err := stored.decode(data.Get(rawKey), false); err != nil {
			t.Fatal(err)
		}
		stored.Data = []byte{255}
		corrupt := storedRowWithIndexTail(&stored, stored.Index)
		ensure(data.Put(rawKey, corrupt))
		callsBefore := calls
		old, next, found, changed, err := tx.TryReindexKey(table, key)
		if !found || changed || err == nil || !strings.Contains(err.Error(), "packed row") || old != stored.ValueMeta() || next != old {
			t.Fatalf("corrupt row = (%+v, %+v, %v, %v, %v)", old, next, found, changed, err)
		}
		if calls != callsBefore || !bytes.Equal(data.Get(rawKey), corrupt) {
			t.Fatal("corrupt row reached indexer or was rewritten")
		}
	})
	db.Read(TxMetadata{}, func(tx *Tx) {
		meta, found, err := tx.TryValidateReindexKey(table, uint64(1))
		if !found || !meta.Exists() || !errors.Is(err, row2.ErrFormat) {
			t.Fatalf("corrupt packed preview = (%+v, %v, %v)", meta, found, err)
		}
	})
}

func TestTryReindexKeyRejectsCorruptIndexTailBeforeDeleting(t *testing.T) {
	schema := new(Schema)
	var idx *IndexDef
	label := "old"
	table := DefineTable(schema, "members", nil, func(b *TableBuilder[uint64]) {
		idx = b.AddIndex[string]("name", nil, IndexOptDeprecatedUnique).IndexDef()
		b.SetIndexer(func(_ uint64, _ kvo.Record, ib *IndexBuilder) { ib.Add(idx, label) })
	})
	db := setup(t, schema)
	db.Write(TxMetadata{}, func(tx *Tx) {
		const key uint64 = 1
		tbl := table.TableDef()
		if _, err := tx.TrySaveRecord(tx.NewRecordEdit(table, key)); err != nil {
			t.Fatal(err)
		}
		data := tbl.dataBucketIn(tx)
		rawKey := tbl.EncodeKey(key)
		var stored value
		if err := stored.decode(bytes.Clone(data.Get(rawKey)), false); err != nil {
			t.Fatal(err)
		}
		label = "new"
		truncated := append(bytes.Clone(stored.Index), 0x80)
		truncated[0] = 2 // A complete first entry precedes the truncated second entry.
		trailing := append(bytes.Clone(stored.Index), 0)
		for _, tail := range [][]byte{truncated, trailing} {
			corrupt := storedRowWithIndexTail(&stored, tail)
			ensure(data.Put(rawKey, corrupt))
			old, next, found, changed, err := tx.TryReindexKey(table, key)
			if !found || changed || err == nil || !strings.Contains(err.Error(), "index tail") || old != stored.ValueMeta() || next != old {
				t.Fatalf("corrupt tail = (%+v, %+v, %v, %v, %v)", old, next, found, changed, err)
			}
			if !bytes.Equal(data.Get(rawKey), corrupt) || tx.LookupKey(idx, "old") != key || tx.LookupKey(idx, "new") != nil {
				t.Fatal("corrupt tail changed row or indexes")
			}
		}
	})
}

func TestTryReindexKeyRejectsCorruptCellReadByIndexer(t *testing.T) {
	schema := new(Schema)
	var idx *IndexDef
	label := "old"
	table := DefineTable(schema, "members", nil, func(b *TableBuilder[uint64]) {
		idx = b.AddIndex[string]("name", nil, IndexOptDeprecatedUnique).IndexDef()
		b.SetIndexer(func(_ uint64, r kvo.Record, ib *IndexBuilder) {
			ib.Add(idx, label)
			child := r.Snapshot().Child(row2.Step{Key: 1})
			child.Get(2, row2.Word)
		})
	})
	db := setup(t, schema)
	db.Write(TxMetadata{}, func(tx *Tx) {
		const key uint64 = 1
		tbl := table.TableDef()
		if _, err := tx.TrySaveRecord(tx.NewRecordEdit(table, key)); err != nil {
			t.Fatal(err)
		}
		data := tbl.dataBucketIn(tx)
		rawKey := tbl.EncodeKey(key)
		var stored value
		if err := stored.decode(data.Get(rawKey), false); err != nil {
			t.Fatal(err)
		}
		var w row2.Writer
		w.Begin(0, "", row2.Object, row2.Compact2)
		w.Put(1, "", values.Bytes([]byte{0x80}), row2.Data)
		w.Finish(true)
		stored.Data = w.BytesWritten()
		if err := tbl.validatePacked(stored.Data); err != nil {
			t.Fatalf("test needs a valid packed envelope: %v", err)
		}
		corrupt := storedRowWithIndexTail(&stored, stored.Index)
		ensure(data.Put(rawKey, corrupt))
		label = "new"
		old, next, found, changed, err := tx.TryReindexKey(table, key)
		if !found || changed || !errors.Is(err, row2.ErrFormat) || !strings.Contains(err.Error(), "index stored row") || old != stored.ValueMeta() || next != old {
			t.Fatalf("corrupt cell = (%+v, %+v, %v, %v, %v)", old, next, found, changed, err)
		}
		if !bytes.Equal(data.Get(rawKey), corrupt) || tx.LookupKey(idx, "old") != key || tx.LookupKey(idx, "new") != nil {
			t.Fatal("indexer recovery changed row or indexes")
		}
	})
	db.Read(TxMetadata{}, func(tx *Tx) {
		meta, found, err := tx.TryValidateReindexKey(table, uint64(1))
		if !found || !meta.Exists() || !errors.Is(err, row2.ErrFormat) || !strings.Contains(err.Error(), "index stored row") {
			t.Fatalf("corrupt cell preview = (%+v, %v, %v)", meta, found, err)
		}
	})
}

func TestTryMetaReadsMalformedEnvelope(t *testing.T) {
	schema := new(Schema)
	var idx *IndexDef
	table := DefineTable(schema, "members", nil, func(b *TableBuilder[uint64]) {
		idx = b.AddIndex[uint64]("key", nil).IndexDef()
		b.SetIndexer(func(key uint64, _ kvo.Record, ib *IndexBuilder) { ib.Add(idx, key) })
	})
	db := setup(t, schema)
	db.Write(TxMetadata{}, func(tx *Tx) {
		for _, key := range []uint64{1, 2} {
			if _, err := tx.TrySaveRecord(tx.NewRecordEdit(table, key)); err != nil {
				t.Fatal(err)
			}
		}
		tbl := table.TableDef()
		ensure(tbl.dataBucketIn(tx).Put(tbl.EncodeKey(uint64(2)), []byte{0xff}))
	})
	db.Read(TxMetadata{}, func(tx *Tx) {
		for _, cursor := range []RawCursor{tx.TableScan(table, FullScan()), tx.IndexScan(idx, FullScan())} {
			if !cursor.Next() {
				t.Fatal("missing first row")
			}
			want := tx.GetMeta(table, uint64(1))
			if meta, err := cursor.TryMeta(); err != nil || meta != want {
				t.Fatalf("valid cursor metadata = (%+v, %v), want %+v", meta, err, want)
			}
			if !cursor.Next() {
				t.Fatal("missing second row")
			}
			var dataErr *DataError
			if meta, err := cursor.TryMeta(); meta.Exists() || !errors.As(err, &dataErr) {
				t.Fatalf("corrupt cursor metadata = (%+v, %v)", meta, err)
			}
		}
		if meta, err := tx.TryGetMeta(table, uint64(1)); err != nil || meta != tx.GetMeta(table, uint64(1)) {
			t.Fatalf("valid point metadata = (%+v, %v)", meta, err)
		}
		var dataErr *DataError
		if meta, err := tx.TryGetMeta(table, uint64(2)); meta.Exists() || !errors.As(err, &dataErr) {
			t.Fatalf("corrupt point metadata = (%+v, %v)", meta, err)
		}
		if meta, err := tx.TryGetMeta(table, uint64(3)); err != nil || meta.Exists() {
			t.Fatalf("missing point metadata = (%+v, %v)", meta, err)
		}
	})
}
