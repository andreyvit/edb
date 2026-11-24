package edb

import (
	"bytes"
	"fmt"
	"reflect"
	"testing"
	"unsafe"

	"github.com/andreyvit/evm"
	"github.com/andreyvit/evm/evmbind"
	"github.com/andreyvit/evm/evmcompiler"
	"github.com/andreyvit/evm/values"
)

func scriptKV(t testing.TB) (*evmbind.Schema, *evm.VM) {
	t.Helper()
	s, err := evmbind.New("db", TransactionBindingSource, evmbind.Options{
		Only: []string{"Tx", "KVTable", "KVCursor", "RawRange"}, Types: []reflect.Type{reflect.TypeFor[Tx](), reflect.TypeFor[KVTable](), reflect.TypeFor[KVCursor](), reflect.TypeFor[RawRange]()},
		Methods: map[string][]string{"Tx": {"KVGetRaw", "KVTableScan"}, "KVCursor": {"Next", "RawKey", "RawValue", "RawIndexKey", "RawValues", "Keys", "IndexKeys"}}, OmitFields: map[string][]string{"KVTable": {"TaggableImpl"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	pkg := s.Bind(nil)
	mod, err := evmcompiler.Compile("kv.go", `import "db"
func FirstKey(c *db.KVCursor) []byte {
	for k := range c.Keys() { return k }
	return nil
}
func FirstIndexKey(c *db.KVCursor) []byte {
	for k := range c.IndexKeys() { return k }
	return nil
}
func YieldRead(tx *db.Tx,t *db.KVTable) byte {
	var result byte
	tx.KVTableScan(t, db.RawRange{}).RawValues()(func(k,v []byte) bool {
		result = v[0]
		return false
	})
	return result
}
func YieldWrite(tx *db.Tx,t *db.KVTable) byte {
	var result byte
	tx.KVTableScan(t, db.RawRange{}).RawValues()(func(k,v []byte) bool {
		k[0]++
		a:=v[1:]
		a[0]++
		result = v[1]
		return false
	})
	return result
}
func YieldEscape(tx *db.Tx,t *db.KVTable) []byte {
	var result []byte
	tx.KVTableScan(t, db.RawRange{}).RawValues()(func(k,v []byte) bool {
		result = v[1:]
		return false
	})
	return result
}
func CursorRead(tx *db.Tx,t *db.KVTable) byte { c:=tx.KVTableScan(t, db.RawRange{}); if !c.Next() {return 0}; return c.RawValue()[0] }
func CursorWrite(tx *db.Tx,t *db.KVTable) byte { c:=tx.KVTableScan(t, db.RawRange{}); if !c.Next() {return 0}; b:=c.RawValue(); a:=b[1:]; a[0]++; return b[1] }
func CursorEscape(tx *db.Tx,t *db.KVTable) []byte { c:=tx.KVTableScan(t, db.RawRange{}); if !c.Next() {return nil}; return c.RawValue()[1:] }
func AssignEmpty(tx *db.Tx) { *tx = db.Tx{} }
func Read(tx *db.Tx,t *db.KVTable) byte { b:=tx.KVGetRaw(t,[]byte("k")); return b[len(b)-1] }
func Write(tx *db.Tx,t *db.KVTable) byte { b:=tx.KVGetRaw(t,[]byte("k")); a:=b[1:]; a[0]++; return b[1] }
func Escape(tx *db.Tx,t *db.KVTable) []byte { return tx.KVGetRaw(t,[]byte("k"))[1:] }
`, pkg)
	if err != nil {
		t.Fatal(err)
	}
	p, err := evm.Link(mod, pkg)
	if err != nil {
		t.Fatal(err)
	}
	vm := p.AcquireVM(t.Context())
	t.Cleanup(vm.Release)
	return s, vm
}

func scriptKVArgs(t testing.TB, s *evmbind.Schema, tx *Tx) []values.Value {
	t.Helper()
	a, err := s.NativePointer(tx)
	if err != nil {
		t.Fatal(err)
	}
	b, err := s.NativePointer(kubets)
	if err != nil {
		t.Fatal(err)
	}
	return []values.Value{a, b}
}

func TestKVGetRawScript(t *testing.T) {
	db := setup(t, basicSchema)
	s, vm := scriptKV(t)
	want := bytes.Repeat([]byte{19}, 4096)
	key := []byte("k")
	db.Write(TxMetadata{}, func(tx *Tx) { tx.KVPutRaw(kubets, key, want) })
	for _, m := range s.Package().Methods {
		switch m.Name {
		case "RawIndexKey", "RawKey", "RawValue":
			if m.Ownership == nil || len(m.Ownership.Borrowed) != 1 {
				t.Fatalf("%s must return borrowed bytes", m.Name)
			}
		}
	}
	var escaped values.Value
	check := func(tx *Tx) {
		args := scriptKVArgs(t, s, tx)
		for _, tc := range []struct {
			name string
			want uint64
		}{{"Read", 19}, {"Write", 20}, {"Escape", 0}, {"CursorRead", 19}, {"CursorWrite", 20}, {"CursorEscape", 0}, {"YieldRead", 19}, {"YieldWrite", 20}, {"YieldEscape", 0}} {
			fn, err := vm.Program().LookupFunction(tc.name, nil)
			if err != nil {
				t.Fatal(err)
			}
			slots := [3]values.Value{args[0], args[1]}
			before := vm.AllocatedBytes()
			if err := vm.Run(fn, slots[:]); err != nil {
				t.Fatal(err)
			}
			used := vm.AllocatedBytes() - before
			if (used >= uint64(len(want))) != (tc.name != "Read" && tc.name != "CursorRead" && tc.name != "YieldRead") {
				t.Fatalf("%s charged %d bytes for a %d-byte value", tc.name, used, len(want))
			}
			if tc.name == "Escape" || tc.name == "CursorEscape" || tc.name == "YieldEscape" {
				escaped = slots[2]
				if escaped.SliceReadData() == nil || escaped.SliceLen() != 4095 {
					t.Fatal("wrong returned slice")
				}
				if escaped.SliceReadData() == unsafe.Pointer(&tx.KVGetRawView(kubets, key)[1]) {
					t.Fatal("escaped mapped backing")
				}
			} else if slots[2].R != tc.want {
				t.Fatalf("%s = %d", tc.name, slots[2].R)
			}
		}
		if !bytes.Equal(tx.KVGetRawView(kubets, key), want) {
			t.Fatal("guest modified database value")
		}
	}
	db.Read(TxMetadata{}, check)
	db.Write(TxMetadata{}, check)
	if *(*byte)(escaped.SliceReadData()) != 19 {
		t.Fatal("escaped byte changed")
	}
}

func TestCursorYieldedKeys(t *testing.T) {
	db := setup(t, basicSchema)
	s, vm := scriptKV(t)
	key := []byte{0x10, 0x12}
	indexKey := []byte{0, 0x55, 0x10, 0x12}
	db.Write(TxMetadata{}, func(tx *Tx) {
		tx.KVPutRaw(wumpets, key, buildKV(0x42, 0x55).Bytes())
	})
	db.Read(TxMetadata{}, func(tx *Tx) {
		for _, tc := range []struct {
			name string
			cur  *KVCursor
			want []byte
		}{
			{"FirstKey", tx.KVTableScan(wumpets, RawRange{}), key},
			{"FirstIndexKey", tx.KVIndexScan(wumpetsByB, RawRange{}), indexKey},
		} {
			fn, err := vm.Program().LookupFunction(tc.name, nil)
			if err != nil {
				t.Fatal(err)
			}
			cursor, err := s.NativePointer(tc.cur)
			if err != nil {
				t.Fatal(err)
			}
			slots := [2]values.Value{cursor}
			if err := vm.Run(fn, slots[:]); err != nil {
				t.Fatal(err)
			}
			v := slots[1]
			got := unsafe.Slice((*byte)(v.SliceReadData()), v.SliceLen())
			if !bytes.Equal(got, tc.want) {
				t.Fatalf("%s returned %x, want %x", tc.name, got, tc.want)
			}
			raw := tc.cur.RawKey()
			if tc.name == "FirstIndexKey" {
				raw = tc.cur.RawIndexKey()
			}
			if &got[0] == &raw[0] {
				t.Fatalf("%s returned storage-backed bytes", tc.name)
			}
		}
	})
}

func TestAssignEmptyScriptTransaction(t *testing.T) {
	db := setup(t, basicSchema)
	s, vm := scriptKV(t)
	fn, err := vm.Program().LookupFunction("AssignEmpty", nil)
	if err != nil {
		t.Fatal(err)
	}
	key := []byte("k")
	db.Write(TxMetadata{}, func(tx *Tx) {
		if err := vm.Run(fn, scriptKVArgs(t, s, tx)[:1]); err != nil {
			t.Fatal(err)
		}
		tx.KVPutRaw(kubets, key, []byte("first"))
	})
	db.Write(TxMetadata{}, func(tx *Tx) {
		if got := string(tx.KVGetRaw(kubets, key)); got != "first" {
			t.Fatalf("second writer read %q", got)
		}
	})
}

func BenchmarkKVGetRawScript(b *testing.B) {
	s, vm := scriptKV(b)
	vm.SetBudget(evm.Limits{})
	for _, size := range []int{64, 4096, 65536} {
		db := setup(b, basicSchema)
		db.Write(TxMetadata{}, func(tx *Tx) { tx.KVPutRaw(kubets, []byte("k"), bytes.Repeat([]byte{19}, size)) })
		db.Read(TxMetadata{}, func(tx *Tx) {
			args := scriptKVArgs(b, s, tx)
			for _, name := range []string{"Read", "Write", "Escape"} {
				b.Run(fmt.Sprintf("%s/%d", name, size), func(b *testing.B) {
					fn, err := vm.Program().LookupFunction(name, nil)
					if err != nil {
						b.Fatal(err)
					}
					slots := [3]values.Value{args[0], args[1]}
					b.ReportAllocs()
					for b.Loop() {
						if err := vm.Run(fn, slots[:]); err != nil {
							b.Fatal(err)
						}
					}
				})
			}
		})
	}
}
