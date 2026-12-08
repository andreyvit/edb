package edb

import (
	"fmt"
	"reflect"

	"github.com/andreyvit/evm/kvo"
	"github.com/andreyvit/evm/kvo/codec/row2"
	"github.com/andreyvit/evm/nativebind"
)

type TableBuilder[Key any] struct {
	tbl              *TableDef
	nativeSchema     kvo.NativeSchema
	migrators        []tableMigrator[Key]
	storageFormat    StorageFormat
	storageFormatSet bool
	generated        *kvo.Generated
	genMode          nativebind.Mode
}

// DefineTable registers a table in scm.
//
// When model is non-nil, its first registered Go struct supplies native storage
// and its first field supplies the primary key, which must match Key. Complete
// models bind the Go struct automatically and default to Compact2 storage (or
// Fast2 / MsgPack via SetStorageFormat). Partial models require explicit
// SetStorageFormat(MsgPack).
//
// When model is nil, the table stores packed KVO records with an explicit
// database key, defaulting to Compact2 (or Fast2 via SetStorageFormat); callers
// can attach a different logical model to each record.
//
// The schema version defaults to 1. f may be nil.
func DefineTable[Key any](scm *Schema, name string, model *kvo.Model, f func(b *TableBuilder[Key])) *Table[Key] {
	scm.init()
	tbl := newTable[Key](scm, name)
	if model != nil {
		types := model.Type().(*kvo.EntityType).NativeTypes()
		if len(types) == 0 {
			panic(fmt.Sprintf("DefineTable(%s): model needs a registered native struct", name))
		}
		tbl.kvoModel = model
		tbl.rowType = types[0]
		tbl.rowTypePtr = reflect.PointerTo(tbl.rowType)
		tbl.rowInfo = reflectTypeWithoutCache(tbl.rowTypePtr)
		if keyType := reflect.TypeFor[Key](); keyType != tbl.rowInfo.keyField.Type {
			panic(fmt.Errorf("DefineTable(%s): Key %v does not match primary key field %v.%s of type %v", name, keyType, tbl.rowType, tbl.rowInfo.keyField.Name, tbl.rowInfo.keyField.Type))
		}
	}
	b := configureTable(tbl, f)

	format := Compact2
	if b.storageFormatSet {
		format = b.storageFormat
	}

	switch {
	case model == nil:
		if b.nativeSchema != nil {
			panic(fmt.Sprintf("DefineTable(%s): tables without a model cannot use SetNativeSchema", name))
		}
		if b.generated != nil {
			panic(fmt.Sprintf("DefineTable(%s): tables without a model cannot use UseGeneratedBindings", name))
		}
		if format != Compact2 && format != Fast2 {
			panic(fmt.Sprintf("DefineTable(%s): tables without a model require Fast2 or Compact2 storage, got %s", name, format))
		}
		tbl.storageFormat = format
		tbl.rowLayout = packedLayout(format)

	default:
		if model.IsPartial() && format != MsgPack {
			panic(fmt.Sprintf("DefineTable(%s): partial model %s only supports MsgPack storage (got %s); call b.SetStorageFormat(edb.MsgPack) or complete the model", name, model.Name(), format))
		}
		tbl.binding = kvo.Bind(tbl.rowType, model)
		if b.generated != nil {
			tbl.binding = tbl.binding.WithGenerated(b.generated, b.genMode)
		}
		if b.nativeSchema != nil {
			tbl.binding = tbl.binding.WithNativeSchema(b.nativeSchema)
		}
		tbl.storageFormat = format
		if format == Compact2 || format == Fast2 {
			tbl.rowLayout = packedLayout(format)
		}
		tbl.validateRecordPrimaryKey()
	}

	scm.addTable(tbl)
	return &Table[Key]{typedTable[Key]{tbl}}
}

func newTable[Key any](scm *Schema, name string) *TableDef {
	keyType := reflect.TypeFor[Key]()
	keyEnc := flatEncodingOf(keyType)
	return &TableDef{
		schema: scm, name: name, nameHash: schemaNameHash(name), pos: len(scm.tables),
		keyType: keyType, keyEnc: keyEnc, zeroKey: keyEnc.encode(nil, reflect.Zero(keyType)),
		latestSchemaVer: 1, valueEnc: defaultValueEncoding, keyStringSep: "|",
		indicesByName: make(map[string]*IndexDef),
	}
}
func packedLayout(format StorageFormat) row2.Layout {
	switch format {
	case Compact2:
		return row2.Compact2
	case Fast2:
		return row2.Fast2
	default:
		panic(fmt.Sprintf("packed storage requires Fast2 or Compact2, got %s", format))
	}
}
func configureTable[Key any](tbl *TableDef, f func(*TableBuilder[Key])) *TableBuilder[Key] {
	b := TableBuilder[Key]{
		tbl: tbl,
	}
	if f != nil {
		f(&b)
	}
	for _, m := range b.migrators {
		if m.toVer > tbl.latestSchemaVer {
			panic(fmt.Sprintf("table %s: migrator version %d exceeds schema version %d", tbl.name, m.toVer, tbl.latestSchemaVer))
		}
	}
	return &b
}

// SetStorageFormat selects the storage format for new keys: MsgPack, Fast2, or
// Compact2. Existing keys keep their format on update until UpgradeRecord
// converts them. When omitted, tables default to Compact2.
func (b *TableBuilder[Key]) SetStorageFormat(format StorageFormat) {
	if b.storageFormatSet {
		panic(fmt.Sprintf("table %s: SetStorageFormat already called", b.tbl.name))
	}
	switch format {
	case MsgPack, Fast2, Compact2:
	default:
		panic(fmt.Sprintf("table %s: invalid storage format %s; expected MsgPack, Fast2, or Compact2", b.tbl.name, format))
	}
	b.storageFormat = format
	b.storageFormatSet = true
}

// UseGeneratedBindings attaches generated KVO accessors for a model-backed table.
func (b *TableBuilder[Key]) UseGeneratedBindings(gen *kvo.Generated, mode nativebind.Mode) {
	if gen == nil {
		panic(fmt.Sprintf("table %s: UseGeneratedBindings requires a non-nil *kvo.Generated", b.tbl.name))
	}
	if b.generated != nil {
		panic(fmt.Sprintf("table %s: UseGeneratedBindings already called", b.tbl.name))
	}
	b.generated = gen
	b.genMode = mode
}

// SetIndexer builds secondary indexes from logical properties on any row format.
// The primary key is supplied separately; records need no stored key property.
// The record and its bytes are borrowed, read-only, and valid only during f.
// Use a presence-significant property when absent and zero index differently.
func (b *TableBuilder[Key]) SetIndexer(f func(Key, kvo.Record, *IndexBuilder)) {
	t := b.tbl
	if t.recordIndexer != nil || f == nil {
		panic("choose one non-nil table indexer")
	}
	t.recordIndexer = func(r kvo.Record, ib *IndexBuilder) {
		f(decodeTypedKey[Key](t, ib.key), r, ib)
	}
}

type tableMigrator[Key any] struct {
	toVer uint64
	apply func(*Tx, Key, *kvo.Editor)
}

// AddMigrator runs f when the stored version is below toVer. Eligible callbacks
// run in registration order, each comparing against the original stored version.
// toVer must be positive and no greater than the final table schema version.
// Native editors update structs in place; encoded editors preserve untouched
// fields. Reads do not persist migrations; saves and reindexing do.
// The callback must not change the primary key or retain the editor.
func (b *TableBuilder[Key]) AddMigrator(toVer uint64, f func(tx *Tx, key Key, edit *kvo.Editor)) {
	if toVer == 0 || f == nil {
		panic("AddMigrator requires a positive version and non-nil callback")
	}
	b.migrators = append(b.migrators, tableMigrator[Key]{toVer, f})
	if b.tbl.migrator == nil {
		b.tbl.migrator = func(tx *Tx, raw []byte, edit *kvo.Editor, oldVer uint64) {
			var key Key
			decoded := false
			for _, m := range b.migrators {
				if oldVer < m.toVer {
					if !decoded {
						key = decodeTypedKey[Key](b.tbl, raw)
						decoded = true
					}
					m.apply(tx, key, edit)
				}
			}
		}
	}
}

func (b *TableBuilder[Key]) Tag(tag *Tag) {
	b.tbl.tags = append(b.tbl.tags, tag)
}

func (b *TableBuilder[Key]) SetSchemaVersion(ver uint64) {
	b.tbl.latestSchemaVer = ver
}

func (b *TableBuilder[Key]) SuppressContentWhenLogging() {
	b.tbl.suppressContent = true
}

// SetNativeSchema shares native field operations and value types with the host VM.
func (b *TableBuilder[Key]) SetNativeSchema(schema kvo.NativeSchema) {
	if schema == nil || b.nativeSchema != nil {
		panic("choose one non-nil native schema")
	}
	b.nativeSchema = schema
}
