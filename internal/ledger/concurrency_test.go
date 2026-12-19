package ledger_test

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/paritycore/paritycore/internal/ledger"
)

// The Double-Spend Gauntlet: $1,000.00 and 200 simultaneous $10.00 withdrawals.
func TestDoubleSpendGauntlet(t *testing.T) {
	e := newEnv(t)
	user, treasury, outflow := e.user("USD"), e.treasury("USD"), e.treasury("USD")
	e.fund(user, treasury, 100_000, "seed") // $1,000.00 in cents

	const workers = 200
	var ok, insufficient, other atomic.Int64
	var firstOther atomic.Value
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			_, err := e.svc.Post(context.Background(), move(fmt.Sprintf("w-%d", i), user, outflow, amt(1000)))
			switch {
			case err == nil:
				ok.Add(1)
			case errors.Is(err, ledger.ErrInsufficientFunds):
				insufficient.Add(1)
			default:
				other.Add(1)
				firstOther.Store(err)
			}
		}(i)
	}
	close(start)
	wg.Wait()

	if ok.Load() != 100 || insufficient.Load() != 100 || other.Load() != 0 {
		t.Fatalf("ok=%d insufficient=%d other=%d (%v)", ok.Load(), insufficient.Load(), other.Load(), firstOther.Load())
	}
	if e.balance(user).Sign() != 0 {
		t.Fatalf("final balance = %v, want 0", e.balance(user))
	}
	if err := e.svc.VerifyInvariants(context.Background()); err != nil {
		t.Fatal(err)
	}
	var debits, credits string
	if err := e.pool.QueryRow(context.Background(), `SELECT
		SUM(amount) FILTER (WHERE direction='DEBIT')::text, SUM(amount) FILTER (WHERE direction='CREDIT')::text FROM postings`).
		Scan(&debits, &credits); err != nil {
		t.Fatal(err)
	}
	if debits != credits {
		t.Fatalf("SUM(debits)=%s != SUM(credits)=%s", debits, credits)
	}
}

// The Deadlock Torture Test: opposing A->B / B->A transfers at the same instant.
func TestDeadlockTortureSortedLocking(t *testing.T) {
	e := newEnv(t)
	a, b, tr := e.user("USD"), e.user("USD"), e.treasury("USD")
	e.fund(a, tr, 1_000_000, "fa")
	e.fund(b, tr, 1_000_000, "fb")

	const workers, perWorker = 100, 20
	var deadlocks, failures atomic.Int64
	var firstErr atomic.Value
	var wg sync.WaitGroup
	start := make(chan struct{})
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(w)))
			<-start
			for i := 0; i < perWorker; i++ {
				from, to := a, b
				if (w+i)%2 == 1 {
					from, to = b, a
				}
				_, err := e.svc.Post(context.Background(), move(fmt.Sprintf("d-%d-%d", w, i), from, to, amt(int64(1+rng.Intn(100)))))
				if err != nil {
					var pgErr *pgconn.PgError
					if errors.As(err, &pgErr) && pgErr.Code == "40P01" {
						deadlocks.Add(1)
					}
					failures.Add(1)
					firstErr.Store(err)
				}
			}
		}(w)
	}
	close(start)
	wg.Wait()

	if deadlocks.Load() != 0 || failures.Load() != 0 {
		t.Fatalf("deadlocks=%d failures=%d first=%v", deadlocks.Load(), failures.Load(), firstErr.Load())
	}
	total := new(big.Int).Add(e.balance(a), e.balance(b))
	if total.Int64() != 2_000_000 {
		t.Fatalf("A+B = %v, want 2000000", total)
	}
	if err := e.svc.VerifyInvariants(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// Control: locking the same two rows in opposite orders really does deadlock,
// so a zero-deadlock result above is meaningful.
func TestUnsortedLockingDeadlocksControl(t *testing.T) {
	e := newEnv(t)
	a, b := e.user("USD"), e.user("USD")
	ctx := context.Background()

	tx1, err := e.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	tx2, err := e.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	lock := `SELECT 1 FROM account_balances WHERE account_id = $1 FOR UPDATE`
	if _, err := tx1.Exec(ctx, lock, a.String()); err != nil {
		t.Fatal(err)
	}
	if _, err := tx2.Exec(ctx, lock, b.String()); err != nil {
		t.Fatal(err)
	}

	errs := make(chan error, 2)
	go func() { _, err := tx1.Exec(ctx, lock, b.String()); _ = tx1.Rollback(ctx); errs <- err }()
	go func() { _, err := tx2.Exec(ctx, lock, a.String()); _ = tx2.Rollback(ctx); errs <- err }()

	deadlocked := 0
	timeout := time.After(15 * time.Second)
	for i := 0; i < 2; i++ {
		select {
		case err := <-errs:
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) && pgErr.Code == "40P01" {
				deadlocked++
			}
		case <-timeout:
			t.Fatal("control timed out")
		}
	}
	if deadlocked != 1 {
		t.Fatalf("expected exactly one deadlock victim, got %d", deadlocked)
	}
}
