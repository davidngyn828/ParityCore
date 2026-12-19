package outbox_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/paritycore/paritycore/internal/outbox"
	"github.com/paritycore/paritycore/internal/testdb"
)

func cfg() outbox.Config {
	return outbox.Config{BatchSize: 10, Lease: time.Minute, MaxAttempts: 3, BaseBackoff: time.Millisecond, PollInterval: time.Millisecond}
}

func enqueue(t *testing.T, pool *pgxpool.Pool, typ string) uuid.UUID {
	t.Helper()
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	agg := uuid.New()
	if err := outbox.Enqueue(ctx, tx, agg, typ, map[string]string{"k": "v"}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	return agg
}

func status(t *testing.T, pool *pgxpool.Pool, agg uuid.UUID) (string, int, string) {
	t.Helper()
	var st string
	var attempts int
	var lastErr *string
	if err := pool.QueryRow(context.Background(),
		`SELECT status, attempts, last_error FROM outbox_events WHERE aggregate_id=$1`, agg.String()).Scan(&st, &attempts, &lastErr); err != nil {
		t.Fatal(err)
	}
	le := ""
	if lastErr != nil {
		le = *lastErr
	}
	return st, attempts, le
}

type counter struct {
	mu sync.Mutex
	n  map[uuid.UUID]int
}

func (c *counter) inc(id uuid.UUID) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.n == nil {
		c.n = map[uuid.UUID]int{}
	}
	c.n[id]++
	return c.n[id]
}

func TestRelayProcessesAndMarksDone(t *testing.T) {
	pool := testdb.NewMigrated(t)
	agg := enqueue(t, pool, "T")
	var got outbox.Event
	r := outbox.NewRelay(pool, cfg(), map[string]outbox.Handler{"T": func(_ context.Context, e outbox.Event) error { got = e; return nil }})
	if err := r.RunUntilIdle(context.Background()); err != nil {
		t.Fatal(err)
	}
	st, attempts, _ := status(t, pool, agg)
	if st != "DONE" || attempts != 1 || got.AggregateID != agg || got.Type != "T" || !strings.Contains(string(got.Payload), `"k"`) {
		t.Fatalf("st=%s attempts=%d event=%+v", st, attempts, got)
	}
}

func TestRelayRetriesWithBackoffThenFails(t *testing.T) {
	pool := testdb.NewMigrated(t)
	agg := enqueue(t, pool, "T")
	var finals []bool
	r := outbox.NewRelay(pool, cfg(), map[string]outbox.Handler{"T": func(_ context.Context, e outbox.Event) error {
		finals = append(finals, e.Final)
		return errors.New("partner down")
	}})
	if err := r.RunUntilIdle(context.Background()); err != nil {
		t.Fatal(err)
	}
	st, attempts, le := status(t, pool, agg)
	if st != "FAILED" || attempts != 3 || !strings.Contains(le, "partner down") {
		t.Fatalf("st=%s attempts=%d last_error=%q", st, attempts, le)
	}
	if fmt.Sprint(finals) != "[false false true]" {
		t.Fatalf("Final flags = %v", finals)
	}
}

func TestRelayManyRelaysProcessEachEventOnce(t *testing.T) {
	pool := testdb.NewMigrated(t)
	const events = 100
	aggs := make([]uuid.UUID, events)
	for i := range aggs {
		aggs[i] = enqueue(t, pool, "T")
	}
	c := &counter{}
	h := map[string]outbox.Handler{"T": func(_ context.Context, e outbox.Event) error {
		time.Sleep(time.Millisecond)
		c.inc(e.AggregateID)
		return nil
	}}
	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := outbox.NewRelay(pool, cfg(), h).RunUntilIdle(context.Background()); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	for _, a := range aggs {
		if c.n[a] != 1 {
			t.Fatalf("aggregate %s handled %d times", a, c.n[a])
		}
		if st, _, _ := status(t, pool, a); st != "DONE" {
			t.Fatalf("status %s", st)
		}
	}
}

func TestRelayReclaimsExpiredLease(t *testing.T) {
	pool := testdb.NewMigrated(t)
	ctx := context.Background()
	stale, held := uuid.New(), uuid.New()
	for agg, interval := range map[uuid.UUID]string{stale: "-1 minute", held: "1 hour"} {
		if _, err := pool.Exec(ctx, `INSERT INTO outbox_events (id, aggregate_id, event_type, payload, status, attempts, available_at)
			VALUES (gen_random_uuid(), $1, 'T', '{}', 'PROCESSING', 1, now() + $2::interval)`, agg.String(), interval); err != nil {
			t.Fatal(err)
		}
	}
	c := &counter{}
	r := outbox.NewRelay(pool, cfg(), map[string]outbox.Handler{"T": func(_ context.Context, e outbox.Event) error { c.inc(e.AggregateID); return nil }})
	n, err := r.RunOnce(ctx)
	if err != nil || n != 1 || c.n[stale] != 1 || c.n[held] != 0 {
		t.Fatalf("n=%d err=%v stale=%d held=%d", n, err, c.n[stale], c.n[held])
	}
}

func TestRelayNoLockDuringHandler(t *testing.T) {
	pool := testdb.NewMigrated(t)
	enqueue(t, pool, "T")
	var probeErr error
	r := outbox.NewRelay(pool, cfg(), map[string]outbox.Handler{"T": func(ctx context.Context, e outbox.Event) error {
		tx, err := pool.Begin(ctx)
		if err != nil {
			probeErr = err
			return nil
		}
		defer tx.Rollback(ctx) //nolint:errcheck
		_, probeErr = tx.Exec(ctx, `SELECT 1 FROM outbox_events WHERE id=$1 FOR UPDATE NOWAIT`, e.ID.String())
		return nil
	}})
	if err := r.RunUntilIdle(context.Background()); err != nil {
		t.Fatal(err)
	}
	if probeErr != nil {
		t.Fatalf("event row was locked while handler ran: %v", probeErr)
	}
}

func TestRelayUnknownEventTypeFails(t *testing.T) {
	pool := testdb.NewMigrated(t)
	agg := enqueue(t, pool, "MYSTERY")
	r := outbox.NewRelay(pool, cfg(), map[string]outbox.Handler{})
	if err := r.RunUntilIdle(context.Background()); err != nil {
		t.Fatal(err)
	}
	st, _, le := status(t, pool, agg)
	if st != "FAILED" || !strings.Contains(le, "no handler") {
		t.Fatalf("st=%s last_error=%q", st, le)
	}
}
