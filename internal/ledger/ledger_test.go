package ledger_test

import (
	"context"
	"math/big"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/paritycore/paritycore/internal/ledger"
	"github.com/paritycore/paritycore/internal/testdb"
)

type env struct {
	t    *testing.T
	pool *pgxpool.Pool
	svc  *ledger.Service
}

func newEnv(t *testing.T) *env {
	t.Helper()
	pool := testdb.NewMigrated(t)
	if _, err := pool.Exec(context.Background(),
		`INSERT INTO assets (code, asset_class, scale) VALUES ('USD','FIAT',2),('BTC','CRYPTO',8)`); err != nil {
		t.Fatal(err)
	}
	return &env{t: t, pool: pool, svc: ledger.New(pool)}
}

func (e *env) account(typ, asset string, allowNeg bool) uuid.UUID {
	e.t.Helper()
	id, err := e.svc.CreateAccount(context.Background(), ledger.AccountSpec{
		OwnerID: "o", AccountType: typ, SubType: "AVAILABLE", AssetCode: asset, AllowNegative: allowNeg})
	if err != nil {
		e.t.Fatal(err)
	}
	return id
}

func (e *env) user(asset string) uuid.UUID     { return e.account("LIABILITY", asset, false) }
func (e *env) treasury(asset string) uuid.UUID { return e.account("ASSET", asset, true) }

func amt(n int64) *big.Int { return big.NewInt(n) }

// move builds a two-leg transfer: debit `from`, credit `to`.
func move(key string, from, to uuid.UUID, n *big.Int) ledger.Transfer {
	cp := n
	if n != nil {
		cp = new(big.Int).Set(n)
	}
	return ledger.Transfer{IdempotencyKey: key, ReferenceType: "WITHDRAWAL", Postings: []ledger.Posting{
		{AccountID: from, Direction: ledger.DebitDir, Amount: n},
		{AccountID: to, Direction: ledger.CreditDir, Amount: cp},
	}}
}

// fund credits a user account from a system treasury account.
func (e *env) fund(user uuid.UUID, treasury uuid.UUID, n int64, key string) {
	e.t.Helper()
	// debit treasury (asset, increases), credit user (liability, increases)
	if _, err := e.svc.Post(context.Background(), move(key, treasury, user, amt(n))); err != nil {
		e.t.Fatalf("fund: %v", err)
	}
}

func (e *env) balance(id uuid.UUID) *big.Int {
	e.t.Helper()
	b, err := e.svc.Balance(context.Background(), id)
	if err != nil {
		e.t.Fatal(err)
	}
	return b
}

func (e *env) count(table string) int {
	e.t.Helper()
	var n int
	if err := e.pool.QueryRow(context.Background(), "SELECT count(*) FROM "+table).Scan(&n); err != nil {
		e.t.Fatal(err)
	}
	return n
}
