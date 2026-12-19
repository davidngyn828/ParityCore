package ledgerschema_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/paritycore/paritycore/internal/testdb"
)

func begin(t *testing.T, f fixture) pgx.Tx {
	t.Helper()
	tx, err := f.pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	return tx
}

func TestBalancedEntryCommits(t *testing.T) {
	f := seed(t, testdb.NewMigrated(t))
	tx := begin(t, f)
	e := entry(t, tx, "k1")
	if err := posting(tx, e, f.a, "DEBIT", "USD", 100); err != nil {
		t.Fatal(err)
	}
	if err := posting(tx, e, f.b, "CREDIT", "USD", 100); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(context.Background()); err != nil {
		t.Fatalf("balanced entry must commit: %v", err)
	}
}

func TestUnbalancedEntryRejectedAtCommit(t *testing.T) {
	f := seed(t, testdb.NewMigrated(t))
	tx := begin(t, f)
	e := entry(t, tx, "k1")
	if err := posting(tx, e, f.a, "DEBIT", "USD", 100); err != nil {
		t.Fatalf("insert must succeed before commit: %v", err)
	}
	if err := posting(tx, e, f.b, "CREDIT", "USD", 90); err != nil {
		t.Fatal(err)
	}
	mustContain(t, tx.Commit(context.Background()), "unbalanced")
}

func TestMultiAssetBalancedPerAsset(t *testing.T) {
	f := seed(t, testdb.NewMigrated(t))
	// extra BTC account to balance BTC leg
	var c2 string
	if err := f.pool.QueryRow(context.Background(), `INSERT INTO accounts (id, owner_id, account_type, sub_type, asset_code, allow_negative)
		VALUES (gen_random_uuid(),'u2','LIABILITY','AVAILABLE','BTC',false) RETURNING id::text`).Scan(&c2); err != nil {
		t.Fatal(err)
	}

	bad := begin(t, f)
	e := entry(t, bad, "bad")
	_ = posting(bad, e, f.a, "DEBIT", "USD", 100)
	_ = posting(bad, e, f.b, "CREDIT", "USD", 100)
	_ = posting(bad, e, f.c, "DEBIT", "BTC", 5)
	mustContain(t, bad.Commit(context.Background()), "unbalanced")

	good := begin(t, f)
	e = entry(t, good, "good")
	_ = posting(good, e, f.a, "DEBIT", "USD", 100)
	_ = posting(good, e, f.b, "CREDIT", "USD", 100)
	_ = posting(good, e, f.c, "DEBIT", "BTC", 5)
	_ = posting(good, e, c2, "CREDIT", "BTC", 5)
	if err := good.Commit(context.Background()); err != nil {
		t.Fatalf("balanced per asset must commit: %v", err)
	}
}

func TestEntryWithZeroPostingsRejected(t *testing.T) {
	f := seed(t, testdb.NewMigrated(t))
	tx := begin(t, f)
	entry(t, tx, "empty")
	mustContain(t, tx.Commit(context.Background()), "no postings")
}

func TestPostingAmountMustBePositive(t *testing.T) {
	f := seed(t, testdb.NewMigrated(t))
	for _, amt := range []int64{0, -5} {
		tx := begin(t, f)
		e := entry(t, tx, "k")
		mustContain(t, posting(tx, e, f.a, "DEBIT", "USD", amt), "amount")
	}
}

func TestPostingAssetMustMatchAccount(t *testing.T) {
	f := seed(t, testdb.NewMigrated(t))
	tx := begin(t, f)
	e := entry(t, tx, "k")
	err := posting(tx, e, f.a, "DEBIT", "BTC", 1) // a is a USD account
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "23503" {
		t.Fatalf("want FK violation 23503, got %v", err)
	}
}

func TestUpdateDeleteTruncateRejected(t *testing.T) {
	f := seed(t, testdb.NewMigrated(t))
	ctx := context.Background()
	tx, _ := f.pool.Begin(ctx)
	e := entry(t, tx, "k")
	_ = posting(tx, e, f.a, "DEBIT", "USD", 100)
	_ = posting(tx, e, f.b, "CREDIT", "USD", 100)
	if _, err := tx.Exec(ctx, `INSERT INTO entry_events (journal_entry_id, status) VALUES ($1,'POSTED')`, e); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	for _, table := range []string{"journal_entries", "postings", "entry_events"} {
		for _, stmt := range []string{
			"UPDATE " + table + " SET created_at = now()",
			"DELETE FROM " + table,
			"TRUNCATE " + table + " CASCADE",
		} {
			_, err := f.pool.Exec(ctx, stmt)
			if err == nil {
				t.Fatalf("%s must fail", stmt)
			}
			mustContain(t, err, "offsetting reversal")
		}
	}
}

func TestIdempotencyKeyUnique(t *testing.T) {
	f := seed(t, testdb.NewMigrated(t))
	ctx := context.Background()
	tx := begin(t, f)
	entry(t, tx, "x")
	_, err := tx.Exec(ctx, `INSERT INTO journal_entries (id, idempotency_key, reference_type) VALUES (gen_random_uuid(),'x','DEPOSIT')`)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "23505" {
		t.Fatalf("want 23505, got %v", err)
	}
}

func TestInvalidEnumsRejected(t *testing.T) {
	f := seed(t, testdb.NewMigrated(t))
	ctx := context.Background()
	if _, err := f.pool.Exec(ctx, `INSERT INTO accounts (id, owner_id, account_type, sub_type, asset_code, allow_negative)
		VALUES (gen_random_uuid(),'u','BOGUS','AVAILABLE','USD',false)`); err == nil {
		t.Fatal("bad account_type must fail")
	}
	tx := begin(t, f)
	e := entry(t, tx, "k")
	mustContain(t, posting(tx, e, f.a, "SIDEWAYS", "USD", 1), "direction")
	tx2 := begin(t, f)
	e2 := entry(t, tx2, "k2")
	if _, err := tx2.Exec(ctx, `INSERT INTO entry_events (journal_entry_id, status) VALUES ($1,'BOGUS')`, e2); err == nil {
		t.Fatal("bad status must fail")
	}
}

// NOTE (Milestone 2): NUMERIC(38,0) silently rounds fractional input (1.5 -> 2).
// The database cannot detect this; the Go layer must reject non-integer amounts.
