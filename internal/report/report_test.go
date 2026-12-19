package report_test

import (
	"bytes"
	"context"
	"math/big"
	"strings"
	"testing"

	"github.com/paritycore/paritycore/internal/ledger"
	"github.com/paritycore/paritycore/internal/report"
	"github.com/paritycore/paritycore/internal/testdb"
)

func TestBuildAndRender(t *testing.T) {
	ctx := context.Background()
	pool := testdb.NewMigrated(t)
	led := ledger.New(pool)
	if _, err := pool.Exec(ctx, `INSERT INTO assets VALUES ('USD','FIAT',2)`); err != nil {
		t.Fatal(err)
	}
	user, err := led.CreateAccount(ctx, ledger.AccountSpec{OwnerID: "alice", AccountType: "LIABILITY", SubType: "AVAILABLE", AssetCode: "USD"})
	if err != nil {
		t.Fatal(err)
	}
	tr, err := led.EnsureSystemAccount(ctx, "system:TREASURY", "ASSET", "AVAILABLE", "USD")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := led.Post(ctx, ledger.Transfer{IdempotencyKey: "f", ReferenceType: "DEPOSIT", Postings: []ledger.Posting{
		{AccountID: tr, Direction: ledger.DebitDir, Amount: big.NewInt(12345)},
		{AccountID: user, Direction: ledger.CreditDir, Amount: big.NewInt(12345)},
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO circuit_breakers (corridor, open, reason) VALUES ('fiat', true, 'dropped payout')`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO recon_discrepancies (id, discrepancy_type, status, delta) VALUES (gen_random_uuid(),'GHOST_CREDIT','APPROVAL_REQUIRED',500)`); err != nil {
		t.Fatal(err)
	}

	rep, err := report.Build(ctx, pool, led)
	if err != nil {
		t.Fatal(err)
	}
	if !rep.InvariantsOK || len(rep.Breakers) != 1 || !rep.Breakers[0].Open || len(rep.Discrepancies) != 1 {
		t.Fatalf("report = %+v", rep)
	}
	found := false
	for _, b := range rep.Balances {
		if b.Owner == "alice" && b.Balance == "12345" {
			found = true
		}
	}
	if !found {
		t.Fatalf("alice's balance missing: %+v", rep.Balances)
	}

	var buf bytes.Buffer
	report.Render(&buf, rep)
	out := buf.String()
	for _, want := range []string{"BALANCES", "SAGAS", "OUTBOX", "CIRCUIT BREAKERS", "DISCREPANCIES", "ALERTS", "alice", "12345", "dropped payout", "GHOST_CREDIT", "INVARIANTS: OK"} {
		if !strings.Contains(out, want) {
			t.Errorf("rendered report missing %q\n%s", want, out)
		}
	}
}
