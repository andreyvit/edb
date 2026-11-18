package main

import (
	"context"
	"os"
)

// This runs the whole example: tables, indexes, scans, edits, a script and a template.
func Example() {
	run(context.Background(), os.Stdout)
	// Output:
	// Alice & Bob: 1000 points
	// VIP balance (Go structs): 1500
	// VIP balance (KVO): 1500
	// VIP bonus (EVM): 100
	// <section class="loyalty-card"><h2>Alice &amp; Bob</h2><p>1000 points available</p><span class="tag">vip</span><span class="tag">newsletter</span></section>
	// After redeeming 200 points: 800
}
