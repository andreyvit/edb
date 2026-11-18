// This example uses a temporary database; it leaves no files behind.
package main

import (
	"context"
	_ "embed"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/andreyvit/edb"
	"github.com/andreyvit/evm"
	"github.com/andreyvit/evm/evmcompiler"
	"github.com/andreyvit/evm/gox"
	"github.com/andreyvit/evm/values"
)

// Guest Go files live under testdata so the native Go compiler leaves them alone.
//
//go:embed testdata/bonus.go
var bonusSource string

//go:embed testdata/card.gox
var cardSource string

func main() {
	run(context.Background(), os.Stdout)
}

func run(ctx context.Context, out io.Writer) {
	dir := must(os.MkdirTemp("", "edb-loyalty-"))
	defer os.RemoveAll(dir)
	db := must(edb.Open(filepath.Join(dir, "customers.db"), DBSchema, edb.Options{}))
	defer db.Close()

	ensure(db.Tx(edb.TxMetadata{Kind: "example:seed"}, true, func(tx *edb.Tx) error {
		CustomerRows.Put(tx, &Customer{
			ID: 101, FirstName: "Alice & Bob", Email: "alice@example.com",
			Tags: []string{"vip", "newsletter"}, PointsEarned: 1250, PointsRedeemed: 250,
		})
		CustomerRows.Put(tx, &Customer{
			ID: 102, FirstName: "Maria", Email: "maria@example.com",
			Tags: []string{"newsletter"}, PointsEarned: 300, PointsRedeemed: 100,
		})
		CustomerRows.Put(tx, &Customer{
			ID: 103, FirstName: "Sam", Email: "sam@example.com",
			Tags: []string{"vip"}, PointsEarned: 800, PointsRedeemed: 300,
		})
		return nil
	}))

	// Compile the script and the template once. A linked program serves many runs.
	models := must(evm.ModelPackage("m", Models))
	vm := evm.New(must(evm.Link(must(evmcompiler.Compile("bonus.go", bonusSource, models)), models)))
	card := must(must(gox.Compile("card.gox", cardSource, models)).Link(models))

	ensure(db.Tx(edb.TxMetadata{}, false, func(tx *edb.Tx) error {
		id, customer := CustomerRows.Lookup(tx, customersByEmailIndex, "alice@example.com")
		if customer == nil {
			return fmt.Errorf("customer not found")
		}
		fmt.Fprintf(out, "%s: %d points\n", customer.FirstName, customer.PointsEarned-customer.PointsRedeemed)
		fmt.Fprintf(out, "VIP balance (Go structs): %d\n", balanceFromStructs(tx, "vip"))
		fmt.Fprintf(out, "VIP balance (KVO): %d\n", balanceFromRecords(tx, "vip"))

		// The script and the template read this record while its transaction is open.
		args := []values.Value{Customers.Get(tx, id).Value()}
		var result [1]values.Value
		ensure(vm.RunWithBudget(ctx, "BonusPoints", args, result[:], evm.Budget{Steps: 10_000}))
		fmt.Fprintf(out, "VIP bonus (EVM): %d\n", result[0].AsInt())
		fmt.Fprintln(out, must(card.Render(ctx, args, gox.RenderOptions{Strict: true})))
		return nil
	}))

	ensure(redeem(db, 101, 200))
	db.Read(func(tx *edb.Tx) {
		fmt.Fprintf(out, "After redeeming 200 points: %d\n", PointBalance(Customers.Get(tx, 101)))
	})
}

// must and ensure keep the example short. An application returns these errors.
func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

func ensure(err error) {
	if err != nil {
		panic(err)
	}
}
