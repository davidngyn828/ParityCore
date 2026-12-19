package recon_test

import (
	"context"
	"math/big"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/paritycore/paritycore/internal/recon"
	"github.com/paritycore/paritycore/internal/testdb"
)

func rec(ref, asset string, amount int64) recon.Record {
	return recon.Record{ExternalRef: ref, Asset: asset, Amount: big.NewInt(amount), Fee: new(big.Int),
		SettledAt: time.Now(), Direction: "OUT", Raw: []byte(`{}`)}
}

func extCount(t *testing.T, pool *pgxpool.Pool) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM external_transactions`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestIngestIdempotentPerBatch(t *testing.T) {
	pool := testdb.NewMigrated(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `INSERT INTO assets VALUES ('USD','FIAT',2)`); err != nil {
		t.Fatal(err)
	}
	recs := []recon.Record{rec("a", "USD", 1), rec("b", "USD", 2)}
	n, err := recon.Ingest(ctx, pool, "fiat", "batch-1", recs)
	if err != nil || n != 2 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	n, err = recon.Ingest(ctx, pool, "fiat", "batch-1", recs)
	if err != nil || n != 0 || extCount(t, pool) != 2 {
		t.Fatalf("re-ingest: n=%d err=%v rows=%d", n, err, extCount(t, pool))
	}
	if n, err = recon.Ingest(ctx, pool, "fiat", "batch-2", recs); err != nil || n != 2 || extCount(t, pool) != 4 {
		t.Fatalf("new batch: n=%d err=%v", n, err)
	}
}

func TestIngestUnknownAssetIsAtomic(t *testing.T) {
	pool := testdb.NewMigrated(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `INSERT INTO assets VALUES ('USD','FIAT',2)`); err != nil {
		t.Fatal(err)
	}
	if _, err := recon.Ingest(ctx, pool, "fiat", "b", []recon.Record{rec("a", "USD", 1), rec("b", "XXX", 2)}); err == nil {
		t.Fatal("unknown asset must fail")
	}
	if extCount(t, pool) != 0 {
		t.Fatal("failed batch must insert nothing")
	}
	if _, err := recon.Ingest(ctx, pool, "fiat", "", []recon.Record{rec("a", "USD", 1)}); err == nil {
		t.Fatal("batch id is required")
	}
}
