package ledger_test

import (
	"context"
	"errors"
	"math/big"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/paritycore/paritycore/internal/ledger"
)

func TestPostMovesBalances(t *testing.T) {
	e := newEnv(t)
	u, v, tr := e.user("USD"), e.user("USD"), e.treasury("USD")
	e.fund(u, tr, 1000, "fund")
	if _, err := e.svc.Post(context.Background(), move("m1", u, v, amt(300))); err != nil {
		t.Fatal(err)
	}
	if e.balance(u).Int64() != 700 || e.balance(v).Int64() != 300 || e.balance(tr).Int64() != 1000 {
		t.Fatalf("balances u=%v v=%v tr=%v", e.balance(u), e.balance(v), e.balance(tr))
	}
}

func TestInsufficientFundsWritesNothing(t *testing.T) {
	e := newEnv(t)
	u, v, tr := e.user("USD"), e.user("USD"), e.treasury("USD")
	e.fund(u, tr, 100, "fund")
	entries, postings := e.count("journal_entries"), e.count("postings")

	_, err := e.svc.Post(context.Background(), move("w1", u, v, amt(101)))
	if !errors.Is(err, ledger.ErrInsufficientFunds) {
		t.Fatalf("want ErrInsufficientFunds, got %v", err)
	}
	if e.balance(u).Int64() != 100 || e.count("journal_entries") != entries || e.count("postings") != postings {
		t.Fatal("failed post must leave no trace")
	}
	// key not consumed by the failure: retry with a payload that fits
	if _, err := e.svc.Post(context.Background(), move("w1", u, v, amt(100))); err != nil {
		t.Fatalf("key must be reusable after a failed post: %v", err)
	}
}

func TestNetDeltaSameAccountBothSides(t *testing.T) {
	e := newEnv(t)
	u, tr := e.user("USD"), e.treasury("USD") // u has balance 0
	tx := ledger.Transfer{IdempotencyKey: "net", ReferenceType: "FEE_ADJUSTMENT", Postings: []ledger.Posting{
		{AccountID: u, Direction: ledger.DebitDir, Amount: amt(10)},
		{AccountID: u, Direction: ledger.CreditDir, Amount: amt(10)},
		{AccountID: tr, Direction: ledger.DebitDir, Amount: amt(5)},
		{AccountID: tr, Direction: ledger.CreditDir, Amount: amt(5)},
	}}
	if _, err := e.svc.Post(context.Background(), tx); err != nil {
		t.Fatalf("net-zero legs on an empty account must succeed: %v", err)
	}
}

func TestInvalidAmounts(t *testing.T) {
	e := newEnv(t)
	u, tr := e.user("USD"), e.treasury("USD")
	tooBig := new(big.Int).Exp(big.NewInt(10), big.NewInt(38), nil)
	maxOK := new(big.Int).Sub(tooBig, big.NewInt(1))
	for name, a := range map[string]*big.Int{"nil": nil, "zero": amt(0), "neg": amt(-1), "2^38digits": tooBig} {
		tx := move("bad-"+name, tr, u, a)
		if a == nil {
			tx.Postings[1].Amount = nil
		}
		if _, err := e.svc.Post(context.Background(), tx); !errors.Is(err, ledger.ErrInvalidAmount) {
			t.Fatalf("%s: want ErrInvalidAmount, got %v", name, err)
		}
	}
	if e.count("journal_entries") != 0 {
		t.Fatal("invalid amounts must write nothing")
	}
	if _, err := e.svc.Post(context.Background(), move("max", tr, u, maxOK)); err != nil {
		t.Fatalf("10^38-1 must be accepted: %v", err)
	}
}

func TestUnbalancedRejected(t *testing.T) {
	e := newEnv(t)
	u, tr := e.user("USD"), e.treasury("USD")
	tx := move("unb", tr, u, amt(10))
	tx.Postings[1].Amount = amt(9)
	if _, err := e.svc.Post(context.Background(), tx); !errors.Is(err, ledger.ErrUnbalanced) {
		t.Fatalf("want ErrUnbalanced, got %v", err)
	}
	if _, err := e.svc.Post(context.Background(), ledger.Transfer{IdempotencyKey: "one", ReferenceType: "DEPOSIT",
		Postings: []ledger.Posting{{AccountID: u, Direction: ledger.CreditDir, Amount: amt(1)}}}); !errors.Is(err, ledger.ErrUnbalanced) {
		t.Fatalf("single posting: want ErrUnbalanced, got %v", err)
	}
}

func TestAccountNotFound(t *testing.T) {
	e := newEnv(t)
	tr := e.treasury("USD")
	_, err := e.svc.Post(context.Background(), move("nf", tr, uuid.New(), amt(1)))
	if !errors.Is(err, ledger.ErrAccountNotFound) {
		t.Fatalf("want ErrAccountNotFound, got %v", err)
	}
}

func TestMultiAssetSwap(t *testing.T) {
	e := newEnv(t)
	uUSD, uBTC := e.user("USD"), e.user("BTC")
	trUSD, trBTC := e.treasury("USD"), e.treasury("BTC")
	e.fund(uUSD, trUSD, 5000, "f1")
	// user pays 5000 USD, receives 7 sat-units BTC; treasury mirrors both legs.
	swap := ledger.Transfer{IdempotencyKey: "swap", ReferenceType: "SWAP", Postings: []ledger.Posting{
		{AccountID: uUSD, Direction: ledger.DebitDir, Amount: amt(5000)},
		{AccountID: trUSD, Direction: ledger.CreditDir, Amount: amt(5000)},
		{AccountID: trBTC, Direction: ledger.DebitDir, Amount: amt(7)},
		{AccountID: uBTC, Direction: ledger.CreditDir, Amount: amt(7)},
	}}
	if _, err := e.svc.Post(context.Background(), swap); err != nil {
		t.Fatal(err)
	}
	if e.balance(uUSD).Sign() != 0 || e.balance(uBTC).Int64() != 7 {
		t.Fatalf("usd=%v btc=%v", e.balance(uUSD), e.balance(uBTC))
	}
}

func TestIdempotentReplay(t *testing.T) {
	e := newEnv(t)
	u, v, tr := e.user("USD"), e.user("USD"), e.treasury("USD")
	e.fund(u, tr, 1000, "fund")
	first, err := e.svc.Post(context.Background(), move("same", u, v, amt(100)))
	if err != nil {
		t.Fatal(err)
	}
	second, err := e.svc.Post(context.Background(), move("same", u, v, amt(100)))
	if err != nil {
		t.Fatal(err)
	}
	if first.Replayed || !second.Replayed || first.EntryID != second.EntryID {
		t.Fatalf("first=%+v second=%+v", first, second)
	}
	if e.balance(v).Int64() != 100 {
		t.Fatalf("moved more than once: %v", e.balance(v))
	}
}

func TestIdempotencyConflict(t *testing.T) {
	e := newEnv(t)
	u, v, tr := e.user("USD"), e.user("USD"), e.treasury("USD")
	e.fund(u, tr, 1000, "fund")
	if _, err := e.svc.Post(context.Background(), move("k", u, v, amt(100))); err != nil {
		t.Fatal(err)
	}
	if _, err := e.svc.Post(context.Background(), move("k", u, v, amt(200))); !errors.Is(err, ledger.ErrIdempotencyConflict) {
		t.Fatalf("want ErrIdempotencyConflict, got %v", err)
	}
}

func TestConcurrentSameKeyPostsOnce(t *testing.T) {
	e := newEnv(t)
	u, v, tr := e.user("USD"), e.user("USD"), e.treasury("USD")
	e.fund(u, tr, 1000, "fund")
	const n = 20
	ids := make([]uuid.UUID, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			r, err := e.svc.Post(context.Background(), move("dup", u, v, amt(100)))
			ids[i], errs[i] = r.EntryID, err
		}(i)
	}
	close(start)
	wg.Wait()
	for i := range errs {
		if errs[i] != nil || ids[i] != ids[0] {
			t.Fatalf("worker %d: id=%v err=%v", i, ids[i], errs[i])
		}
	}
	if e.balance(v).Int64() != 100 || e.count("journal_entries") != 2 { // fund + dup
		t.Fatalf("v=%v entries=%d", e.balance(v), e.count("journal_entries"))
	}
}
