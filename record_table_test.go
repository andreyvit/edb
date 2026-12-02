package edb

import (
	"testing"

	"github.com/andreyvit/evm/kvo"
	"github.com/andreyvit/evm/kvo/codec/row2"
	"github.com/andreyvit/evm/values"
)

func TestRecordTable(t *testing.T) {
	type key struct{ Owner, Model, ID uint64 }
	schema := new(Schema)
	customer := DefineRecordTable(schema, "customer-data", Compact2, func(*TableBuilder[key]) {})
	tenant := DefineRecordTable(schema, "tenant-data", Compact2, func(*TableBuilder[key]) {})
	props := kvo.NewSchema()
	title := kvo.NewProp(props, 1, "title", kvo.TMachineString, nil)
	list := kvo.NewModel(props, kvo.NewEntityType(props, "list"), func(b *kvo.ModelBuilder) {
		b.Prop(props.MustPropByCode(title))
	})
	first := key{7, 4, 0}
	second := key{7, 4, 12}
	db := setup(t, schema)
	db.Write(TxMetadata{}, func(tx *Tx) {
		edit := customer.New(tx, first)
		if err := edit.Editor().WithModel(list).TrySetValue(title, values.String("Summer")); err != nil {
			t.Fatal(err)
		}
		customer.Save(tx, edit)
		row, rev, err := customer.TryGet(tx, first)
		if err != nil || row.Snapshot().Layout() != row2.Compact2 || rev.ModCount != 1 {
			t.Fatalf("insert: rev=%+v err=%v", rev, err)
		}
		customer.Put(tx, second, row.WithModel(list))
		tenant.Put(tx, first, row)
		edit = customer.Edit(tx, first)
		if err := edit.Editor().WithModel(list).TrySetValue(title, values.String("Winter")); err != nil {
			t.Fatal(err)
		}
		customer.Save(tx, edit)
		if _, err := tx.TryPutRecordChecked(customer, first, row, rev); err == nil {
			t.Fatal("stale revision replaced a list")
		}
	})
	var mark ScanBookmark
	db.Read(TxMetadata{}, func(tx *Tx) {
		c := tx.TableScan(customer, RangeScan(first, second, true, true))
		if !c.Next() || c.Record().WithModel(list).GetValue(title).AsString() != "Winter" {
			t.Fatal("scan missed the updated singleton")
		}
		record, meta, err := tx.DecodeRecordMemento(customer, c.RawKey(), c.ValueMemento())
		if err != nil || meta.ModCount != 2 || record.WithModel(list).GetValue(title).AsString() != "Winter" {
			t.Fatalf("exported record: rev=%+v err=%v", meta, err)
		}
		mark = c.Bookmark()
	})
	db.Write(TxMetadata{}, func(tx *Tx) {
		c := tx.TableScan(customer, RangeScan(first, second, true, true).Resume(mark))
		if !c.Next() || c.Record().WithModel(list).GetValue(title).AsString() != "Summer" || c.Next() {
			t.Fatal("resume missed the second row")
		}
		tx.Reindex(customer, nil)
		if !customer.Delete(tx, first) || tenant.Get(tx, first).Missing() {
			t.Fatal("delete affected the wrong table")
		}
	})
}

func TestRecordTableReplication(t *testing.T) {
	schema := new(Schema)
	table := DefineRecordTable(schema, "records", Fast2, func(*TableBuilder[uint64]) {})
	sink := &replicationTestSink{}
	source := openReplicationTest(t, schema, replicationCaptureOptions(sink))
	replica := openReplicationTest(t, schema, replicationApplyOptions())
	source.Write(TxMetadata{}, func(tx *Tx) {
		requireRecordPanic(t, func() {
			tx.OnChange(map[*TableDef]ChangeFlags{table.TableDef(): ChangeFlagNotify | ChangeFlagIncludeNewGoStruct}, func(*Tx, *Change) {})
		})
		var notified bool
		tx.OnChange(map[*TableDef]ChangeFlags{table.TableDef(): ChangeFlagNotify | ChangeFlagIncludeNewRecord}, func(_ *Tx, change *Change) {
			notified = change.HasNewRecord()
		})
		table.Put(tx, 2, kvo.Encoded(row2.Empty(row2.Compact2)))
		if !notified {
			t.Fatal("missing record change notification")
		}
	})
	group := sink.snapshot()[0]
	if err := replica.ApplyReplication(group); err != nil {
		t.Fatal(err)
	}
	replica.Read(TxMetadata{}, func(tx *Tx) {
		r := table.Get(tx, 2)
		if r.Missing() || r.Snapshot().Layout() != row2.Fast2 {
			t.Fatal("replica lost packed record or format")
		}
	})
	bad := *group
	bad.TransactionID++
	bad.Changes = append([]ReplicationChange(nil), group.Changes...)
	bad.Changes[0].Value.Flags = uint64(vfDefault)
	if err := replica.ApplyReplication(&bad); err == nil {
		t.Fatal("replica accepted MessagePack")
	}
	bad.Changes[0].Value.Flags = uint64(vfKVO)
	bad.Changes[0].Value.Data = []byte{255}
	if err := replica.ApplyReplication(&bad); err == nil {
		t.Fatal("replica accepted damaged packed data")
	}
}
