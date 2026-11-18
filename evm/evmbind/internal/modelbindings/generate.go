//go:build ignore

package main

import (
	"github.com/andreyvit/edb/evm/evmbind"
	"github.com/andreyvit/edb/evm/evmbind/internal/modeldata"
	"github.com/andreyvit/edb/evm/evmbind/internal/modelhost"
	"os"
)

func main() {
	_, dep, err := modeldata.Declarations()
	if err != nil {
		panic(err)
	}
	b, err := evmbind.GenerateWithImports("host", "github.com/andreyvit/edb/evm/evmbind/internal/modelhost", "modelbindings", modelhost.Source, map[string]*evmbind.Schema{"github.com/andreyvit/edb/evm/evmbind/internal/modeldata": dep})
	if err != nil {
		panic(err)
	}
	if err = os.WriteFile("native_gen.go", b, 0644); err != nil {
		panic(err)
	}
}
