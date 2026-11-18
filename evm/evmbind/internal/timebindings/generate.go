//go:build ignore

package main

import (
	"github.com/andreyvit/edb/evm/evmbind"
	"github.com/andreyvit/edb/evm/evmbind/internal/timedata"
	"os"
)

func main() {
	b, err := evmbind.GenerateTypesWithOptions("host/timecontext", "github.com/andreyvit/edb/evm/evmbind/internal/timedata", "timebindings", timedata.Source, nil, evmbind.Options{Methods: map[string][]string{"Context": {"Echo", "Pointer"}}})
	if err != nil {
		panic(err)
	}
	if err := os.WriteFile("native_gen.go", b, 0644); err != nil {
		panic(err)
	}
}
