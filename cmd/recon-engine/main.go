// Command recon-engine runs reconciliation on a fixed interval.
package main

import (
	"context"
	"errors"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/paritycore/paritycore/internal/ledger"
	"github.com/paritycore/paritycore/internal/rails"
	"github.com/paritycore/paritycore/internal/recon"
	"github.com/paritycore/paritycore/internal/saga"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	dsn := os.Getenv("PARITY_DSN")
	if dsn == "" {
		dsn = "postgres://parity:parity@localhost:5432/parity?sslmode=disable"
	}
	interval := 30 * time.Second
	if v := os.Getenv("PARITY_RECON_INTERVAL"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			log.Fatalf("PARITY_RECON_INTERVAL: %v", err)
		}
		interval = d
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	led := ledger.New(pool)
	orch := saga.New(pool, led, map[string]rails.Rail{
		"fiat":   rails.NewFiatRail(rails.MockOptions{}),
		"crypto": rails.NewCryptoCustody(rails.MockOptions{}),
	}, 5*time.Second)

	log.Println("recon-engine started, interval", interval)
	for {
		cfg, err := recon.Bootstrap(ctx, led, pool)
		if err == nil {
			var rep recon.Report
			rep, err = recon.NewEngine(pool, led, orch, cfg).Run(ctx)
			if err == nil && rep.Processed > 0 {
				log.Printf("reconciled %d records: %+v", rep.Processed, rep.Discrepancies)
			}
		}
		if err != nil && !errors.Is(err, recon.ErrRunInProgress) && ctx.Err() == nil {
			log.Println("reconciliation error:", err)
		}
		select {
		case <-time.After(interval):
		case <-ctx.Done():
			return
		}
	}
}
