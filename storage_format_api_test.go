package edb

import (
	"errors"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/andreyvit/edb/internal/statrow"
	"github.com/andreyvit/evm/kvo"
	"github.com/andreyvit/evm/kvo/codec/row2"
	"github.com/andreyvit/evm/nativebind"
	"github.com/andreyvit/evm/values"
)

func TestDefineTableNoModelDefaultsAndValidation(t *testing.T) {
	t.Run("default Compact2 with nil callback", func(t *testing.T) {
		scm := new(Schema)
		tbl := DefineTable[uint64](scm, "records", nil, nil)
		if tbl.TableDef().StorageFormat() != Compact2 || tbl.TableDef().rowLayout != row2.Compact2 {
			t.Fatalf("got format=%v layout=%v, want Compact2", tbl.TableDef().StorageFormat(), tbl.TableDef().rowLayout)
		}
		db := setup(t, scm)
		db.Write(TxMetadata{}, func(tx *Tx) {
			edit := tbl.New(tx, 1)
			edit.Editor().Packed().Set([]row2.Step{{Key: 1}}, values.String("hello"), row2.Data)
			tbl.Save(tx, edit)
			got := tbl.Get(tx, 1)
			if got.Missing() || got.Snapshot().Layout() != row2.Compact2 || got.Snapshot().Get(1, row2.Data).AsString() != "hello" {
				t.Fatalf("unexpected compact2 row: missing=%v layout=%v", got.Missing(), got.Snapshot().Layout())
			}
			if _, err := tx.TryUpgradeRecord(tbl, uint64(1)); !errors.Is(err, ErrNoRecordBinding) {
				t.Fatalf("TryUpgradeRecord err = %v, want ErrNoRecordBinding", err)
			}
		})
	})

	t.Run("Fast2 allowed", func(t *testing.T) {
		scm := new(Schema)
		tbl := DefineTable(scm, "records", nil, func(b *TableBuilder[uint64]) {
			b.SetStorageFormat(Fast2)
		})
		if tbl.TableDef().StorageFormat() != Fast2 || tbl.TableDef().rowLayout != row2.Fast2 {
			t.Fatalf("got format=%v layout=%v, want Fast2", tbl.TableDef().StorageFormat(), tbl.TableDef().rowLayout)
		}
		db := setup(t, scm)
		db.Write(TxMetadata{}, func(tx *Tx) {
			edit := tbl.New(tx, 1)
			edit.Editor().Packed().Set([]row2.Step{{Key: 1}}, values.String("fast"), row2.Data)
			tbl.Save(tx, edit)
			got := tbl.Get(tx, 1)
			if got.Missing() || got.Snapshot().Layout() != row2.Fast2 || got.Snapshot().Get(1, row2.Data).AsString() != "fast" {
				t.Fatalf("unexpected fast2 row: missing=%v layout=%v", got.Missing(), got.Snapshot().Layout())
			}
		})
	})

	t.Run("invalid options panic", func(t *testing.T) {
		assertRegistrationPanic(t, "require Fast2 or Compact2", func() {
			DefineTable(new(Schema), "records", nil, func(b *TableBuilder[uint64]) {
				b.SetStorageFormat(MsgPack)
			})
		})
		assertRegistrationPanic(t, "cannot use UseGeneratedBindings", func() {
			DefineTable(new(Schema), "records", nil, func(b *TableBuilder[uint64]) {
				b.UseGeneratedBindings(&statrow.Static, nativebind.StaticOnly)
			})
		})
		assertRegistrationPanic(t, "cannot use SetNativeSchema", func() {
			DefineTable(new(Schema), "records", nil, func(b *TableBuilder[uint64]) {
				b.SetNativeSchema(tableNativeSchema{})
			})
		})
	})
}

func TestCompleteModelDefaultsToCompact2(t *testing.T) {
	type item struct {
		ID    uint64 `msgpack:"-" kvo:"-"`
		Name  string `msgpack:"name" kvo:"name"`
		Score int64  `msgpack:"score" kvo:"score"`
	}
	ks := kvo.NewSchema()
	name := kvo.NewStringProp[string](ks, 1, "name", kvo.TMachineString)
	score := kvo.NewSignedProp[int64](ks, 2, "score", kvo.TInt64)
	model := kvo.NewModel(ks, kvo.NewEntityType(ks, "item", reflect.TypeFor[item]()), func(b *kvo.ModelBuilder) {
		b.Prop(name)
		b.Prop(score)
	})

	// nil callback must also work and default to Compact2.
	bare := DefineTable[uint64](new(Schema), "bare", model, nil).TableDef()
	if bare.StorageFormat() != Compact2 || bare.rowLayout != row2.Compact2 || bare.binding == nil || bare.binding.IsPartial() {
		t.Fatalf("unexpected bare table state: format=%v layout=%v binding=%v partial=%v", bare.StorageFormat(), bare.rowLayout, bare.binding != nil, bare.binding != nil && bare.binding.IsPartial())
	}

	scm := new(Schema)
	var byName *Index[string]
	tbl := DefineTable(scm, "items", model, func(b *TableBuilder[uint64]) {
		byName = b.AddIndex("name", func(_ *Tx, _ values.Value, r kvo.Record, yield func(string)) {
			yield(r.Get(name))
		})
	})
	rows := tbl.Rows[item]()
	if tbl.TableDef().StorageFormat() != Compact2 || tbl.TableDef().rowLayout != row2.Compact2 {
		t.Fatalf("default format=%v layout=%v", tbl.TableDef().StorageFormat(), tbl.TableDef().rowLayout)
	}

	db := setup(t, scm)
	db.Write(TxMetadata{}, func(tx *Tx) {
		rows.Put(tx, &item{ID: 1, Name: "alpha", Score: 10})
		rows.Put(tx, &item{ID: 2, Name: "beta", Score: 20})
	})
	db.Read(TxMetadata{}, func(tx *Tx) {
		if got := rows.Get(tx, 1); got == nil || *got != (item{ID: 1, Name: "alpha", Score: 10}) {
			t.Fatalf("Get = %+v", got)
		}
		r := tbl.Get(tx, 1)
		if r.MessagePack() != nil || r.Snapshot().Layout() != row2.Compact2 || r.Get(score) != 10 {
			t.Fatalf("expected Compact2 record, got mp=%v layout=%v", r.MessagePack() != nil, r.Snapshot().Layout())
		}
		if id, found := rows.Lookup(tx, byName, "beta"); id != 2 || found == nil || found.Score != 20 {
			t.Fatalf("Lookup = %d, %+v", id, found)
		}
		var count int
		for row := range rows.Scan(tx).Rows() {
			count++
			if row.Score != int64(row.ID)*10 {
				t.Fatalf("scan row = %+v", row)
			}
		}
		if count != 2 {
			t.Fatalf("scan count = %d, want 2", count)
		}
	})
}

func TestCompleteModelMsgPackReadsAndUpdatesPackedRows(t *testing.T) {
	type item struct {
		ID   uint64 `msgpack:"-" kvo:"-"`
		Name string `msgpack:"name" kvo:"name"`
	}
	ks := kvo.NewSchema()
	name := kvo.NewStringProp[string](ks, 1, "name", kvo.TMachineString)
	model := kvo.NewModel(ks, kvo.NewEntityType(ks, "item", reflect.TypeFor[item]()), func(b *kvo.ModelBuilder) {
		b.Prop(name)
	})

	path := filepath.Join(t.TempDir(), "rolling.db")
	open := func(format StorageFormat) (*DB, *Table[uint64], *Index[string]) {
		scm := new(Schema)
		var idx *Index[string]
		tbl := DefineTable(scm, "items", model, func(b *TableBuilder[uint64]) {
			b.SetStorageFormat(format)
			idx = b.AddIndex("name", func(_ *Tx, _ values.Value, r kvo.Record, yield func(string)) {
				yield(r.Get(name))
			})
		})
		db, err := Open(path, scm, Options{IsTesting: true})
		if err != nil {
			t.Fatal(err)
		}
		return db, tbl, idx
	}

	// Newer binary writes a Compact2 row (key 1) and a Fast2 row (key 2).
	db, tbl, _ := open(Compact2)
	db.Write(TxMetadata{}, func(tx *Tx) {
		tbl.Rows[item]().Put(tx, &item{ID: 1, Name: "compact-orig"})
	})
	db.Close()

	db, tbl, _ = open(Fast2)
	db.Write(TxMetadata{}, func(tx *Tx) {
		tbl.Rows[item]().Put(tx, &item{ID: 2, Name: "fast-orig"})
	})
	db.Close()

	// Older binary configured with MsgPack still has a complete binding:
	// - inserts new keys as MsgPack
	// - reads Compact2 & Fast2 rows written by newer binaries
	// - updates Compact2 & Fast2 rows preserving their vfKVO layouts
	// - refuses UpgradeRecord since target format is MsgPack
	db, tbl, idx := open(MsgPack)
	defer db.Close()
	if tbl.TableDef().binding == nil || tbl.TableDef().binding.IsPartial() || tbl.TableDef().StorageFormat() != MsgPack {
		t.Fatalf("expected complete binding on MsgPack table")
	}
	rows := tbl.Rows[item]()
	db.Write(TxMetadata{}, func(tx *Tx) {
		rows.Put(tx, &item{ID: 3, Name: "msgpack-new"})
		if r := tbl.Get(tx, 3); r.MessagePack() == nil || r.Get(name) != "msgpack-new" {
			t.Fatal("new insert on MsgPack table did not write MsgPack")
		}
		if ok, err := tx.TryUpgradeRecord(tbl, uint64(3)); ok || err == nil {
			t.Fatalf("TryUpgradeRecord on MsgPack table succeeded: ok=%v err=%v", ok, err)
		}

		// Read packed rows via Go struct, Record, and index lookup.
		if got := rows.Get(tx, 1); got == nil || got.Name != "compact-orig" {
			t.Fatalf("Get(1) = %+v", got)
		}
		if got := rows.Get(tx, 2); got == nil || got.Name != "fast-orig" {
			t.Fatalf("Get(2) = %+v", got)
		}
		if id, ok := tbl.LookupKey(tx, idx, "compact-orig"); !ok || id != 1 {
			t.Fatalf("LookupKey(compact-orig) = %d, %v", id, ok)
		}

		// Update Compact2 row via Go struct Put -> must preserve Compact2 layout.
		rows.Put(tx, &item{ID: 1, Name: "compact-updated"})
		if r := tbl.Get(tx, 1); r.MessagePack() != nil || r.Snapshot().Layout() != row2.Compact2 || r.Get(name) != "compact-updated" {
			t.Fatalf("Compact2 update changed layout or value: mp=%v layout=%v name=%q", r.MessagePack() != nil, r.Snapshot().Layout(), r.Get(name))
		}

		// Update Fast2 row via RecordEdit -> must preserve Fast2 layout.
		edit := tbl.Edit(tx, 2)
		edit.Set(name, "fast-updated")
		tbl.Save(tx, edit)
		if r := tbl.Get(tx, 2); r.MessagePack() != nil || r.Snapshot().Layout() != row2.Fast2 || r.Get(name) != "fast-updated" {
			t.Fatalf("Fast2 update changed layout or value: mp=%v layout=%v name=%q", r.MessagePack() != nil, r.Snapshot().Layout(), r.Get(name))
		}

		// Update Fast2 row via PutRecordChecked with a MsgPack-backed record -> must preserve Fast2 layout.
		_, meta, err := tbl.TryGet(tx, 2)
		if err != nil {
			t.Fatal(err)
		}
		mpRec := tbl.Get(tx, 3)
		if !tbl.PutChecked(tx, 2, mpRec, meta) {
			t.Fatal("PutChecked did not update row 2")
		}
		if r := tbl.Get(tx, 2); r.MessagePack() != nil || r.Snapshot().Layout() != row2.Fast2 || r.Get(name) != "msgpack-new" {
			t.Fatalf("PutChecked on Fast2 row changed layout or value")
		}
	})
}

func TestPartialModelValidationAndRejectsPackedRows(t *testing.T) {
	type row struct {
		ID      uint64 `msgpack:"-" kvo:"-"`
		Name    string `msgpack:"name"`
		Private string `msgpack:"private"`
	}
	ksPartial := kvo.NewSchema()
	partialName := kvo.NewStringProp[string](ksPartial, 1, "name", kvo.TMachineString)
	partialModel := kvo.NewModel(ksPartial, kvo.NewEntityType(ksPartial, "row"), func(b *kvo.ModelBuilder) {
		b.Partial()
		b.Prop(partialName)
	})
	partialModel.RegisterNativeType(reflect.TypeFor[row](), map[kvo.PropCode]string{1: "Name"})

	ksComplete := kvo.NewSchema()
	completeName := kvo.NewStringProp[string](ksComplete, 1, "name", kvo.TMachineString)
	completePrivate := kvo.NewStringProp[string](ksComplete, 2, "private", kvo.TMachineString)
	completeModel := kvo.NewModel(ksComplete, kvo.NewEntityType(ksComplete, "row"), func(b *kvo.ModelBuilder) {
		b.Prop(completeName)
		b.Prop(completePrivate)
	})
	completeModel.RegisterNativeType(reflect.TypeFor[row](), map[kvo.PropCode]string{1: "Name", 2: "Private"})

	// Partial model must panic under default Compact2, explicit Compact2, and Fast2.
	assertRegistrationPanic(t, "partial model", func() {
		DefineTable[uint64](new(Schema), "rows", partialModel, nil)
	})
	assertRegistrationPanic(t, "partial model", func() {
		DefineTable(new(Schema), "rows", partialModel, func(b *TableBuilder[uint64]) {
			b.SetStorageFormat(Compact2)
		})
	})
	assertRegistrationPanic(t, "partial model", func() {
		DefineTable(new(Schema), "rows", partialModel, func(b *TableBuilder[uint64]) {
			b.SetStorageFormat(Fast2)
		})
	})
	// Partial model accepts UseGeneratedBindings (WithGenerated supports partial bindings).
	partialGenTbl := DefineTable(new(Schema), "rows", partialModel, func(b *TableBuilder[uint64]) {
		b.SetStorageFormat(MsgPack)
		b.UseGeneratedBindings(&statrow.Static, nativebind.Automatic)
	})
	if partialGenTbl.TableDef().binding == nil || !partialGenTbl.TableDef().binding.IsPartial() {
		t.Fatal("partial model with UseGeneratedBindings must stay partial")
	}

	// Write a vfKVO row using the complete model, then reopen with the partial model on MsgPack.
	path := filepath.Join(t.TempDir(), "partial.db")
	completeSchema := new(Schema)
	completeTbl := DefineTable[uint64](completeSchema, "rows", completeModel, nil)
	db, err := Open(path, completeSchema, Options{IsTesting: true})
	if err != nil {
		t.Fatal(err)
	}
	db.Write(TxMetadata{}, func(tx *Tx) {
		completeTbl.Rows[row]().Put(tx, &row{ID: 1, Name: "packed", Private: "secret"})
	})
	db.Close()

	partialSchema := new(Schema)
	partialTbl := DefineTable(partialSchema, "rows", partialModel, func(b *TableBuilder[uint64]) {
		b.SetStorageFormat(MsgPack)
	})
	if partialTbl.TableDef().binding == nil || !partialTbl.TableDef().binding.IsPartial() || partialTbl.TableDef().StorageFormat() != MsgPack {
		t.Fatalf("unexpected partial table state")
	}
	db, err = Open(path, partialSchema, Options{IsTesting: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.Write(TxMetadata{}, func(tx *Tx) {
		// Normal MsgPack inserts and reads work.
		partialTbl.Rows[row]().Put(tx, &row{ID: 2, Name: "mp", Private: "kept"})
		if got := partialTbl.Rows[row]().Get(tx, 2); got == nil || *got != (row{ID: 2, Name: "mp", Private: "kept"}) {
			t.Fatalf("Get(2) = %+v", got)
		}

		// Reading or editing a vfKVO row fails with ErrNoRecordBinding.
		if _, _, err := partialTbl.TryGet(tx, 1); !errors.Is(err, ErrNoRecordBinding) {
			t.Fatalf("TryGet(packed) err = %v, want ErrNoRecordBinding", err)
		}
		if _, _, err := partialTbl.Rows[row]().TryGet(tx, 1); !errors.Is(err, ErrNoRecordBinding) {
			t.Fatalf("Rows.TryGet(packed) err = %v, want ErrNoRecordBinding", err)
		}
		if _, err := tx.TryOpenRecordEdit(partialTbl, uint64(1)); !errors.Is(err, ErrNoRecordBinding) {
			t.Fatalf("TryOpenRecordEdit(packed) err = %v, want ErrNoRecordBinding", err)
		}
		if _, err := tx.TryUpgradeRecord(partialTbl, uint64(2)); !errors.Is(err, ErrNoRecordBinding) {
			t.Fatalf("TryUpgradeRecord(mp) err = %v, want ErrNoRecordBinding", err)
		}
		// Overwriting an existing vfKVO row via Go struct Put must also reject with ErrNoRecordBinding.
		func() {
			defer func() {
				if err, ok := recover().(error); !ok || !errors.Is(err, ErrNoRecordBinding) {
					t.Fatalf("Put(packed) panic = %v, want ErrNoRecordBinding", err)
				}
			}()
			partialTbl.Rows[row]().Put(tx, &row{ID: 1, Name: "overwrite", Private: "secret"})
		}()
	})
}

func TestUseGeneratedBindingsValidation(t *testing.T) {
	_, model := statrow.Model()
	assertRegistrationPanic(t, "non-nil *kvo.Generated", func() {
		DefineTable(new(Schema), "state", model, func(b *TableBuilder[uint64]) {
			b.UseGeneratedBindings(nil, nativebind.StaticOnly)
		})
	})
	assertRegistrationPanic(t, "UseGeneratedBindings already called", func() {
		DefineTable(new(Schema), "state", model, func(b *TableBuilder[uint64]) {
			b.UseGeneratedBindings(&statrow.Static, nativebind.StaticOnly)
			b.UseGeneratedBindings(&statrow.Static, nativebind.StaticOnly)
		})
	})
}

func TestStorageFormatMsgPackEncodeDecodeAndString(t *testing.T) {
	if MsgPack.String() != "MsgPack" || Fast1.String() != "Fast1" || Fast2.String() != "Fast2" || Compact2.String() != "Compact2" || JSON.String() != "JSON" {
		t.Fatalf("unexpected String(): %q %q %q %q %q", MsgPack, Fast1, Fast2, Compact2, JSON)
	}
	type payload struct {
		Name  string `msgpack:"name" json:"name"`
		Count int    `msgpack:"count" json:"count"`
	}
	want := payload{Name: "alpha", Count: 42}

	raw := MsgPack.EncodeValue(nil, reflect.ValueOf(want))
	var got payload
	if err := MsgPack.DecodeValue(raw, reflect.ValueOf(&got)); err != nil {
		t.Fatalf("MsgPack.DecodeValue: %v", err)
	}
	if got != want {
		t.Fatalf("MsgPack round-trip: got %+v, want %+v", got, want)
	}

	rawJSON := JSON.EncodeValue(nil, reflect.ValueOf(want))
	var gotJSON payload
	if err := JSON.DecodeValue(rawJSON, reflect.ValueOf(&gotJSON)); err != nil {
		t.Fatalf("JSON.DecodeValue: %v", err)
	}
	if gotJSON != want {
		t.Fatalf("JSON round-trip: got %+v, want %+v", gotJSON, want)
	}
}
