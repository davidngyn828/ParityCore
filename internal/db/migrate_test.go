package db_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/paritycore/paritycore/internal/db"
	"github.com/paritycore/paritycore/internal/testdb"
)

func TestMigrateAppliesInOrderAndIsIdempotent(t *testing.T) {
	ctx := context.Background()
	pool := testdb.New(t)
	dir := t.TempDir()
	write(t, dir, "002_b.sql", "INSERT INTO t VALUES (2);")
	write(t, dir, "001_a.sql", "CREATE TABLE t (n int); INSERT INTO t VALUES (1);")

	if err := db.Migrate(ctx, pool, dir); err != nil {
		t.Fatal(err)
	}
	if err := db.Migrate(ctx, pool, dir); err != nil {
		t.Fatalf("second run must be a no-op: %v", err)
	}
	var count int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM schema_migrations").Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 2 {
		t.Fatalf("schema_migrations rows = %d, want 2", count)
	}
	var first int
	if err := pool.QueryRow(ctx, "SELECT n FROM t ORDER BY ctid LIMIT 1").Scan(&first); err != nil || first != 1 {
		t.Fatalf("order wrong: first=%d err=%v", first, err)
	}
}

func TestMigrateRollsBackFailedFile(t *testing.T) {
	ctx := context.Background()
	pool := testdb.New(t)
	dir := t.TempDir()
	write(t, dir, "001_bad.sql", "CREATE TABLE half (n int); SELECT nope FROM missing;")

	if err := db.Migrate(ctx, pool, dir); err == nil {
		t.Fatal("expected error")
	}
	var exists bool
	if err := pool.QueryRow(ctx, "SELECT to_regclass('half') IS NOT NULL").Scan(&exists); err != nil {
		t.Fatal(err)
	}
	if exists {
		t.Fatal("table from failed migration must be rolled back")
	}
}

func write(t *testing.T, dir, name, body string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
}
