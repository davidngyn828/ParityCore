package main

import (
	"context"
	"fmt"
	"os"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/paritycore/paritycore/internal/db"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "migrate" {
		if err := runMigrate(); err != nil {
			fmt.Fprintln(os.Stderr, "migrate:", err)
			os.Exit(1)
		}
		return
	}
	fmt.Println("parity-api (scaffold); usage: parity-api migrate")
}

func runMigrate() error {
	ctx := context.Background()
	dsn := os.Getenv("PARITY_DSN")
	if dsn == "" {
		dsn = "postgres://parity:parity@localhost:5432/parity?sslmode=disable"
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return err
	}
	defer pool.Close()
	dir := os.Getenv("PARITY_MIGRATIONS_DIR")
	if dir == "" {
		dir = "migrations"
	}
	return db.Migrate(ctx, pool, dir)
}
