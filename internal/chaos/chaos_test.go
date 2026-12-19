package chaos_test

import (
	"context"
	"testing"

	"github.com/paritycore/paritycore/internal/chaos"
	"github.com/paritycore/paritycore/internal/ledger"
	"github.com/paritycore/paritycore/internal/testdb"
)

func TestRunPassesOnFreshDatabase(t *testing.T) {
	pool := testdb.NewMigrated(t)
	led := ledger.New(pool)
	res, err := chaos.Run(context.Background(), led, pool)
	if err != nil {
		t.Fatal(err)
	}
	ds := res.DoubleSpend
	if !ds.Pass || ds.Succeeded != 100 || ds.Rejected != 100 || ds.Errors != 0 || ds.Ops != 200 || ds.TPS <= 0 || ds.P99Millis <= 0 {
		t.Fatalf("double spend: %+v", ds)
	}
	dl := res.Deadlock
	if !dl.Pass || dl.Errors != 0 || dl.Deadlocks != 0 || dl.Ops != 2000 || dl.TPS <= 0 {
		t.Fatalf("deadlock: %+v", dl)
	}
	if !res.InvariantsOK || !res.Pass {
		t.Fatalf("result: %+v", res)
	}
}

func TestRunTwiceOnSameDatabase(t *testing.T) {
	pool := testdb.NewMigrated(t)
	led := ledger.New(pool)
	for i := 0; i < 2; i++ {
		res, err := chaos.Run(context.Background(), led, pool)
		if err != nil || !res.Pass {
			t.Fatalf("run %d: res=%+v err=%v", i, res, err)
		}
	}
}
