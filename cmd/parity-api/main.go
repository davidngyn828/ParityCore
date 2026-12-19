// Command parity-api serves the REST API and offers migrate / report subcommands.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/paritycore/paritycore/internal/api"
	"github.com/paritycore/paritycore/internal/db"
	"github.com/paritycore/paritycore/internal/ledger"
	"github.com/paritycore/paritycore/internal/rails"
	"github.com/paritycore/paritycore/internal/report"
	"github.com/paritycore/paritycore/internal/saga"
)

func main() {
	cmd := "serve"
	if len(os.Args) > 1 {
		cmd = os.Args[1]
	}
	var err error
	switch cmd {
	case "serve":
		err = serve()
	case "migrate":
		err = migrate()
	case "report":
		err = printReport()
	default:
		err = fmt.Errorf("unknown command %q (use serve | migrate | report)", cmd)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, cmd+":", err)
		os.Exit(1)
	}
}

func connect(ctx context.Context) (*pgxpool.Pool, error) {
	dsn := os.Getenv("PARITY_DSN")
	if dsn == "" {
		dsn = "postgres://parity:parity@localhost:5432/parity?sslmode=disable"
	}
	return pgxpool.New(ctx, dsn)
}

func migrate() error {
	ctx := context.Background()
	pool, err := connect(ctx)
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

func printReport() error {
	ctx := context.Background()
	pool, err := connect(ctx)
	if err != nil {
		return err
	}
	defer pool.Close()
	rep, err := report.Build(ctx, pool, ledger.New(pool))
	if err != nil {
		return err
	}
	report.Render(os.Stdout, rep)
	return nil
}

func serve() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	pool, err := connect(ctx)
	if err != nil {
		return err
	}
	defer pool.Close()

	led := ledger.New(pool)
	orch := saga.New(pool, led, map[string]rails.Rail{
		"fiat":   rails.NewFiatRail(rails.MockOptions{}),
		"crypto": rails.NewCryptoCustody(rails.MockOptions{}),
	}, 5*time.Second)

	addr := os.Getenv("PARITY_ADDR")
	if addr == "" {
		addr = ":8080"
	}
	srv := &http.Server{Addr: addr, Handler: api.New(api.Deps{Pool: pool, Ledger: led, Orch: orch}).Handler(), ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdown)
	}()
	log.Println("parity-api listening on", addr)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
