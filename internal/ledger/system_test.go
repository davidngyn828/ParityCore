package ledger_test

import (
	"context"
	"math/big"
	"sync"
	"testing"

	"github.com/google/uuid"
)

func TestEnsureSystemAccountIdempotentAndConcurrent(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	const n = 10
	ids := make([]uuid.UUID, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			id, err := e.svc.EnsureSystemAccount(ctx, "system:TREASURY", "ASSET", "AVAILABLE", "USD")
			if err != nil {
				t.Error(err)
			}
			ids[i] = id
		}(i)
	}
	wg.Wait()
	for _, id := range ids {
		if id != ids[0] || id == uuid.Nil {
			t.Fatalf("ids differ: %v", ids)
		}
	}
	if e.count("accounts") != 1 {
		t.Fatalf("accounts = %d", e.count("accounts"))
	}
	if _, err := e.svc.EnsureSystemAccount(ctx, "user:1", "ASSET", "AVAILABLE", "USD"); err == nil {
		t.Fatal("non-system owner must be rejected")
	}
}

func TestStatementRunningBalance(t *testing.T) {
	e := newEnv(t)
	u, v, tr := e.user("USD"), e.user("USD"), e.treasury("USD")
	e.fund(u, tr, 1000, "f")
	if _, err := e.svc.Post(context.Background(), move("w", u, v, amt(300))); err != nil {
		t.Fatal(err)
	}
	if _, err := e.svc.Post(context.Background(), move("d", v, u, amt(50))); err != nil {
		t.Fatal(err)
	}
	lines, err := e.svc.Statement(context.Background(), u)
	if err != nil {
		t.Fatal(err)
	}
	want := []int64{1000, 700, 750}
	if len(lines) != 3 {
		t.Fatalf("lines = %d", len(lines))
	}
	for i, l := range lines {
		if l.Running.Cmp(big.NewInt(want[i])) != 0 {
			t.Fatalf("line %d running=%v want %d", i, l.Running, want[i])
		}
	}
	if lines[len(lines)-1].Running.Cmp(e.balance(u)) != 0 {
		t.Fatal("last running balance must equal account balance")
	}
	if _, err := e.svc.Statement(context.Background(), uuid.New()); err == nil {
		t.Fatal("unknown account must error")
	}
}
