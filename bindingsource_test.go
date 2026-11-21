package edb_test

import (
	"reflect"
	"testing"
	"testing/fstest"

	"github.com/andreyvit/edb"
	"github.com/andreyvit/evm"
	"github.com/andreyvit/evm/evmbind"
	"github.com/andreyvit/evm/evmcompiler"
	"github.com/andreyvit/evm/values"
)

func TestValueMetaSourceBinding(t *testing.T) {
	schema, err := evmbind.New("db", edb.BindingSource, evmbind.Options{Types: []reflect.Type{reflect.TypeFor[edb.ValueMeta]()}})
	if err != nil {
		t.Fatal(err)
	}
	pkg := schema.Bind(nil)
	module, err := evmcompiler.Compile("metadata.go", `import "db"
 func Run() bool {
   missing := db.ValueMeta{}
   meta := db.ValueMeta{SchemaVer: 3, ModCount: 7}
   previous := db.ValueMeta{ModCount: 6}
   return missing.IsMissing() && !missing.Exists() && meta.Exists() &&
     !meta.IsMissing() && meta.IsModified(previous) && !meta.IsModified(meta) &&
     meta.SchemaVer == 3 && meta.ModCount == 7
 }`, pkg)
	if err != nil {
		t.Fatal(err)
	}
	program, err := evm.Link(module, pkg)
	if err != nil {
		t.Fatal(err)
	}
	var result [1]values.Value
	if err := runBoundTest(t, program, result[:]); err != nil {
		t.Fatal(err)
	}
	if result[0].R != 1 {
		t.Fatal("native metadata methods or fields differ")
	}
}

func TestTransactionSourceRangeFunctions(t *testing.T) {
	schema, err := evmbind.New("db", edb.TransactionBindingSource, evmbind.Options{
		Only:      []string{},
		Methods:   map[string][]string{"RawRange": {"Reversed"}},
		Functions: map[string]any{"RawII": edb.RawII, "RawPrefix": edb.RawPrefix, "RawOO": edb.RawOO},
	})
	if err != nil {
		t.Fatal(err)
	}
	pkg := schema.Bind(nil)
	module, err := evmcompiler.Compile("ranges.go", `import "db"
 func Run() bool {
  lower:=[]byte("a");r:=db.RawII(lower,[]byte("z")).Reversed()
  lower[0]='b'
  p:=db.RawPrefix(lower)
  return string(r.Lower)=="b" && string(r.Upper)=="z" && r.LowerInc && r.UpperInc && r.Reverse && string(p.Prefix)=="b" && db.RawOO().Lower==nil
 }`, pkg)
	if err != nil {
		t.Fatal(err)
	}
	program, err := evm.Link(module, pkg)
	if err != nil {
		t.Fatal(err)
	}
	var out [1]values.Value
	if err := runBoundTest(t, program, out[:]); err != nil || out[0].R != 1 {
		t.Fatal(out, err)
	}
}

type SourceRangeBox struct{ Range edb.RawRange }

func TestTransactionSourceImportedRange(t *testing.T) {
	dep, err := evmbind.New("db", edb.TransactionBindingSource, evmbind.Options{Only: []string{}, Functions: map[string]any{"RawII": edb.RawII}})
	if err != nil {
		t.Fatal(err)
	}
	files := fstest.MapFS{"api.go": {Data: []byte(`package consumer
 import "github.com/andreyvit/edb"
 type SourceRangeBox struct{Range edb.RawRange}
 func Make()SourceRangeBox{panic("native")}
 `)}}
	schema, err := evmbind.New("consumer", files, evmbind.Options{
		Only:      []string{},
		Imports:   map[string]*evmbind.Schema{"github.com/andreyvit/edb": dep},
		Functions: map[string]any{"Make": func() SourceRangeBox { return SourceRangeBox{edb.RawII([]byte("a"), []byte("z"))} }},
	})
	if err != nil {
		t.Fatal(err)
	}
	packages := []evm.Package{dep.Bind(nil), schema.Bind(nil)}
	module, err := evmcompiler.Compile("imports.go", `import("db";"consumer");func Run()bool{var r db.RawRange=consumer.Make().Range;return string(r.Lower)=="a" && r.LowerInc && r.UpperInc}`, packages...)
	if err != nil {
		t.Fatal(err)
	}
	program, err := evm.Link(module, packages...)
	if err != nil {
		t.Fatal(err)
	}
	var out [1]values.Value
	if err := runBoundTest(t, program, out[:]); err != nil || out[0].R != 1 {
		t.Fatal(out, err)
	}
}

func runBoundTest(t *testing.T, p *evm.Program, out []values.Value) error {
	t.Helper()
	fn, err := p.LookupFunction("Run", &evm.Signature{Results: []*values.Type{values.BoolType}})
	if err != nil {
		return err
	}
	vm := p.AcquireVM(t.Context())
	defer vm.Release()
	return vm.Run(fn, out)
}
