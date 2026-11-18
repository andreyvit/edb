//go:build ignore

package main

import (
	"github.com/andreyvit/edb/evm/evmbind"
	"github.com/andreyvit/edb/evm/evmbind/internal/modeldata"
	"github.com/andreyvit/edb/evm/evmbind/internal/mutablehost"
	"os"
)

func main() {
	_, dep, err := modeldata.Declarations()
	if err != nil {
		panic(err)
	}
	b, err := evmbind.GenerateWithOptions("host", "github.com/andreyvit/edb/evm/evmbind/internal/mutablehost", "mutablebindings", mutablehost.Source, evmbind.Options{Imports: map[string]*evmbind.Schema{"github.com/andreyvit/edb/evm/evmbind/internal/modeldata": dep}, Mutable: mutablehost.Annotations()})
	if err != nil {
		panic(err)
	}
	if err = os.WriteFile("native_gen.go", b, 0644); err != nil {
		panic(err)
	}
}
