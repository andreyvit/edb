package edb

import (
	"bytes"
	"context"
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
		Only: []string{"Tx", "KVTable"}, Types: []reflect.Type{reflect.TypeFor[Tx](), reflect.TypeFor[KVTable]()},
		Methods: map[string][]string{"Tx": {"KVGetRaw"}}, OmitFields: map[string][]string{"KVTable": {"TaggableImpl"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	pkg := s.Bind(nil)
	mod, err := evmcompiler.Compile("kv.go", `import "db"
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
	return s, evm.New(p)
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
	var escaped values.Value
	check := func(tx *Tx) {
		args := scriptKVArgs(t, s, tx)
		for _, tc := range []struct {
			name string
			want uint64
		}{{"Read", 19}, {"Write", 20}, {"Escape", 0}} {
			var out [1]values.Value
			before := vm.AllocatedBytes()
			if err := vm.Run(context.Background(), tc.name, args, out[:]); err != nil {
				t.Fatal(err)
			}
			used := vm.AllocatedBytes() - before
			if (used >= uint64(len(want))) != (tc.name != "Read") {
				t.Fatalf("%s charged %d bytes for a %d-byte value", tc.name, used, len(want))
			}
			if tc.name == "Escape" {
				escaped = out[0]
				if escaped.SliceReadData() == nil || escaped.SliceLen() != 4095 {
					t.Fatal("wrong returned slice")
				}
				if escaped.SliceReadData() == unsafe.Pointer(&tx.KVGetRawView(kubets, key)[1]) {
					t.Fatal("escaped mapped backing")
				}
			} else if out[0].R != tc.want {
				t.Fatalf("%s = %d", tc.name, out[0].R)
			}
		}
		if !bytes.Equal(tx.KVGetRawView(kubets, key), want) {
			t.Fatal("guest modified database value")
		}
	}
	db.Read(check)
	db.Write(TxMetadata{}, check)
	if *(*byte)(escaped.SliceReadData()) != 19 {
		t.Fatal("escaped byte changed")
	}
}

func BenchmarkKVGetRawScript(b *testing.B) {
	s, vm := scriptKV(b)
	vm.Limits.AllocationBytes = ^uint64(0)
	vm.Limits.Allocations = ^uint64(0)
	for _, size := range []int{64, 4096, 65536} {
		db := setup(b, basicSchema)
		db.Write(TxMetadata{}, func(tx *Tx) { tx.KVPutRaw(kubets, []byte("k"), bytes.Repeat([]byte{19}, size)) })
		db.Read(func(tx *Tx) {
			args := scriptKVArgs(b, s, tx)
			for _, name := range []string{"Read", "Write", "Escape"} {
				b.Run(fmt.Sprintf("%s/%d", name, size), func(b *testing.B) {
					var out [1]values.Value
					ctx := context.Background()
					b.ReportAllocs()
					for b.Loop() {
						if err := vm.Run(ctx, name, args, out[:]); err != nil {
							b.Fatal(err)
						}
					}
				})
			}
		})
	}
}
