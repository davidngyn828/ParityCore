package ledger_test

import (
	"context"
	"testing"
)

func TestVerifyInvariantsPassesAfterActivity(t *testing.T) {
	e := newEnv(t)
	u, v, tr := e.user("USD"), e.user("USD"), e.treasury("USD")
	if err := e.svc.VerifyInvariants(context.Background()); err != nil {
		t.Fatalf("empty ledger: %v", err)
	}
	e.fund(u, tr, 1000, "f")
	if _, err := e.svc.Post(context.Background(), move("m", u, v, amt(250))); err != nil {
		t.Fatal(err)
	}
	if err := e.svc.VerifyInvariants(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestVerifyInvariantsDetectsBalanceDrift(t *testing.T) {
	e := newEnv(t)
	u, tr := e.user("USD"), e.treasury("USD")
	e.fund(u, tr, 1000, "f")
	if _, err := e.pool.Exec(context.Background(),
		`UPDATE account_balances SET posted_balance = posted_balance + 1 WHERE account_id = $1`, u.String()); err != nil {
		t.Fatal(err)
	}
	if err := e.svc.VerifyInvariants(context.Background()); err == nil {
		t.Fatal("drift must be detected")
	}
}
