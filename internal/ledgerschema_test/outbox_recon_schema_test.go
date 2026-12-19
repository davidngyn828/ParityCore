package ledgerschema_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/paritycore/paritycore/internal/testdb"
)

func committedEntry(t *testing.T, f fixture, key string) string {
	t.Helper()
	ctx := context.Background()
	tx, err := f.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	e := entry(t, tx, key)
	if err := posting(tx, e, f.a, "DEBIT", "USD", 10); err != nil {
		t.Fatal(err)
	}
	if err := posting(tx, e, f.b, "CREDIT", "USD", 10); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	return e
}

func sqlState(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code
	}
	return ""
}

func TestOutboxDefaultsAndStatusCheck(t *testing.T) {
	pool := testdb.NewMigrated(t)
	ctx := context.Background()
	var status string
	var attempts int
	err := pool.QueryRow(ctx, `INSERT INTO outbox_events (id, aggregate_id, event_type, payload)
		VALUES (gen_random_uuid(), gen_random_uuid(), 'EXTERNAL_PAYOUT_REQUESTED', '{}') RETURNING status, attempts`).Scan(&status, &attempts)
	if err != nil {
		t.Fatal(err)
	}
	if status != "PENDING" || attempts != 0 {
		t.Fatalf("defaults: status=%s attempts=%d", status, attempts)
	}
	_, err = pool.Exec(ctx, `INSERT INTO outbox_events (id, aggregate_id, event_type, payload, status)
		VALUES (gen_random_uuid(), gen_random_uuid(), 'X', '{}', 'BOGUS')`)
	if sqlState(err) != "23514" {
		t.Fatalf("want check violation, got %v", err)
	}
}

func TestSagaStateCheckAndReservationFK(t *testing.T) {
	f := seed(t, testdb.NewMigrated(t))
	ctx := context.Background()
	e := committedEntry(t, f, "res1")
	if _, err := f.pool.Exec(ctx, `INSERT INTO sagas (id, saga_type, state, reservation_entry_id, corridor)
		VALUES (gen_random_uuid(), 'PAYOUT', 'RESERVED', $1, 'ACH-USD')`, e); err != nil {
		t.Fatalf("valid saga: %v", err)
	}
	if _, err := f.pool.Exec(ctx, `INSERT INTO sagas (id, saga_type, state, reservation_entry_id, corridor)
		VALUES (gen_random_uuid(), 'PAYOUT', 'NOPE', $1, 'ACH-USD')`, e); sqlState(err) != "23514" {
		t.Fatalf("bad state: %v", err)
	}
	if _, err := f.pool.Exec(ctx, `INSERT INTO sagas (id, saga_type, state, reservation_entry_id, corridor)
		VALUES (gen_random_uuid(), 'PAYOUT', 'RESERVED', gen_random_uuid(), 'ACH-USD')`); sqlState(err) != "23503" {
		t.Fatalf("missing reservation entry: %v", err)
	}
}

func TestApiIdempotencyKeyPrimary(t *testing.T) {
	pool := testdb.NewMigrated(t)
	ctx := context.Background()
	q := `INSERT INTO api_idempotency (key, request_hash, response_status, response_body) VALUES ('k','h',201,'{}')`
	if _, err := pool.Exec(ctx, q); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, q); sqlState(err) != "23505" {
		t.Fatalf("want 23505, got %v", err)
	}
}

func TestExternalTransactionsAllowDuplicateRefs(t *testing.T) {
	f := seed(t, testdb.NewMigrated(t))
	q := `INSERT INTO external_transactions (id, partner_id, external_ref, idempotency_ref, asset_code, amount, settled_at, raw_payload)
		VALUES (gen_random_uuid(), 'bank1', 'ref1', 'idem1', 'USD', 100, now(), '{}')`
	for i := 0; i < 2; i++ {
		if _, err := f.pool.Exec(context.Background(), q); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}
}

func TestExternalAmountMustBePositive(t *testing.T) {
	f := seed(t, testdb.NewMigrated(t))
	_, err := f.pool.Exec(context.Background(), `INSERT INTO external_transactions (id, partner_id, external_ref, asset_code, amount, settled_at, raw_payload)
		VALUES (gen_random_uuid(), 'bank1', 'r', 'USD', 0, now(), '{}')`)
	if sqlState(err) != "23514" {
		t.Fatalf("want check violation, got %v", err)
	}
}

func TestDiscrepancyTypeAndStatusChecks(t *testing.T) {
	pool := testdb.NewMigrated(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `INSERT INTO recon_discrepancies (id, discrepancy_type, status, delta)
		VALUES (gen_random_uuid(), 'GHOST_CREDIT', 'OPEN', 500)`); err != nil {
		t.Fatalf("valid: %v", err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO recon_discrepancies (id, discrepancy_type, status, delta)
		VALUES (gen_random_uuid(), 'WEIRD', 'OPEN', 1)`); sqlState(err) != "23514" {
		t.Fatalf("bad type: %v", err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO recon_discrepancies (id, discrepancy_type, status, delta)
		VALUES (gen_random_uuid(), 'GHOST_CREDIT', 'WEIRD', 1)`); sqlState(err) != "23514" {
		t.Fatalf("bad status: %v", err)
	}
}

func TestCircuitBreakerDefaultsClosed(t *testing.T) {
	pool := testdb.NewMigrated(t)
	var open bool
	var approvers int
	err := pool.QueryRow(context.Background(), `INSERT INTO circuit_breakers (corridor) VALUES ('ACH-USD')
		RETURNING open, cardinality(approved_by)`).Scan(&open, &approvers)
	if err != nil {
		t.Fatal(err)
	}
	if open || approvers != 0 {
		t.Fatalf("open=%v approvers=%d", open, approvers)
	}
}
