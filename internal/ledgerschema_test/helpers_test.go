package ledgerschema_test

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type fixture struct {
	pool    *pgxpool.Pool
	a, b, c string // a,b: USD accounts; c: BTC account
}

// seed inserts assets USD(2)/BTC(8) and accounts a, b (USD) and c (BTC).
func seed(t *testing.T, pool *pgxpool.Pool) fixture {
	t.Helper()
	ctx := context.Background()
	mustExec(t, pool, `INSERT INTO assets (code, asset_class, scale) VALUES ('USD','FIAT',2), ('BTC','CRYPTO',8)`)
	f := fixture{pool: pool}
	for _, p := range []struct {
		dst   *string
		asset string
	}{{&f.a, "USD"}, {&f.b, "USD"}, {&f.c, "BTC"}} {
		err := pool.QueryRow(ctx, `INSERT INTO accounts (id, owner_id, account_type, sub_type, asset_code, allow_negative)
			VALUES (gen_random_uuid(), 'u1', 'LIABILITY', 'AVAILABLE', $1, false) RETURNING id::text`, p.asset).Scan(p.dst)
		if err != nil {
			t.Fatal(err)
		}
	}
	return f
}

func mustExec(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), sql, args...); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

// entry inserts a journal entry and returns its id within tx.
func entry(t *testing.T, tx pgx.Tx, key string) string {
	t.Helper()
	var id string
	err := tx.QueryRow(context.Background(), `INSERT INTO journal_entries (id, idempotency_key, reference_type)
		VALUES (gen_random_uuid(), $1, 'DEPOSIT') RETURNING id::text`, key).Scan(&id)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func posting(tx pgx.Tx, entryID, account, dir, asset string, amount int64) error {
	_, err := tx.Exec(context.Background(), `INSERT INTO postings (id, journal_entry_id, account_id, direction, amount, asset_code)
		VALUES (gen_random_uuid(), $1, $2, $3, $4, $5)`, entryID, account, dir, amount, asset)
	return err
}

func mustContain(t *testing.T, err error, substr string) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), substr) {
		t.Fatalf("want error containing %q, got %v", substr, err)
	}
}
