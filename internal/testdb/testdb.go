// Package testdb provides throwaway PostgreSQL databases for tests.
package testdb

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/paritycore/paritycore/internal/db"
)

const defaultDSN = "postgres://parity:parity@postgres:5432/postgres?sslmode=disable"

func adminDSN() string {
	if v := os.Getenv("PARITY_TEST_DSN"); v != "" {
		return v
	}
	return defaultDSN
}

// New creates a fresh, empty database and returns a pool connected to it.
// The database is dropped when the test finishes.
func New(t *testing.T) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()

	admin, err := pgxpool.New(ctx, adminDSN())
	if err != nil {
		t.Fatalf("connect admin: %v", err)
	}
	b := make([]byte, 6)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	name := "parity_" + hex.EncodeToString(b)
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		admin.Close()
		t.Fatalf("create database: %v", err)
	}

	u, err := url.Parse(adminDSN())
	if err != nil {
		t.Fatal(err)
	}
	u.Path = "/" + name
	pool, err := pgxpool.New(ctx, u.String())
	if err != nil {
		t.Fatalf("connect test db: %v", err)
	}
	t.Cleanup(func() {
		pool.Close()
		_, _ = admin.Exec(ctx, "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)")
		admin.Close()
	})
	return pool
}

// NewMigrated is New plus all migrations from the repo's migrations/ directory.
func NewMigrated(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool := New(t)
	_, file, _, _ := runtime.Caller(0)
	dir := filepath.Join(filepath.Dir(file), "..", "..", "migrations")
	if err := db.Migrate(context.Background(), pool, dir); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	return pool
}
