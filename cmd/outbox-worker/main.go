// Command outbox-worker runs the outbox relay and saga orchestrator against
// mock fiat and crypto rails.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/paritycore/paritycore/internal/ledger"
	"github.com/paritycore/paritycore/internal/outbox"
	"github.com/paritycore/paritycore/internal/rails"
	"github.com/paritycore/paritycore/internal/saga"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "outbox-worker:", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	dsn := os.Getenv("PARITY_DSN")
	if dsn == "" {
		dsn = "postgres://parity:parity@localhost:5432/parity?sslmode=disable"
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return err
	}
	defer pool.Close()

	railMap := map[string]rails.Rail{
		"fiat":   rails.NewFiatRail(rails.MockOptions{RejectRate: 0.05, TimeoutRate: 0.05, Seed: time.Now().UnixNano()}),
		"crypto": rails.NewCryptoCustody(rails.MockOptions{RejectRate: 0.02, TimeoutRate: 0.05, Seed: time.Now().UnixNano()}),
	}
	orch := saga.New(pool, ledger.New(pool), railMap, 5*time.Second)
	relay := outbox.NewRelay(pool, outbox.Config{BatchSize: 20}, map[string]outbox.Handler{
		saga.EventPayoutRequested: orch.Handle,
	})
	log.Println("outbox-worker started")
	return relay.Run(ctx)
}
