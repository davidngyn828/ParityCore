// Package outbox implements the transactional outbox relay.
//
// Producers call Enqueue inside their own transaction. The relay claims events
// with FOR UPDATE SKIP LOCKED, marks them PROCESSING with a lease, and commits
// before calling the handler, so no database lock is held during external I/O.
package outbox

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Event struct {
	ID          uuid.UUID
	AggregateID uuid.UUID
	Type        string
	Payload     []byte
	Attempts    int  // including this delivery
	Final       bool // true on the last allowed attempt
}

type Handler func(ctx context.Context, e Event) error

type Config struct {
	BatchSize    int
	Lease        time.Duration // PROCESSING lease; expired leases are reclaimed
	MaxAttempts  int
	BaseBackoff  time.Duration // doubled per failed attempt
	PollInterval time.Duration
}

type Relay struct {
	pool     *pgxpool.Pool
	cfg      Config
	handlers map[string]Handler
}

func NewRelay(pool *pgxpool.Pool, cfg Config, handlers map[string]Handler) *Relay {
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 10
	}
	if cfg.Lease <= 0 {
		cfg.Lease = 30 * time.Second
	}
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = 5
	}
	if cfg.BaseBackoff <= 0 {
		cfg.BaseBackoff = 100 * time.Millisecond
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 200 * time.Millisecond
	}
	return &Relay{pool: pool, cfg: cfg, handlers: handlers}
}

// Enqueue writes an event inside the caller's transaction.
func Enqueue(ctx context.Context, tx pgx.Tx, aggregateID uuid.UUID, eventType string, payload any) error {
	id, err := uuid.NewV7()
	if err != nil {
		return err
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO outbox_events (id, aggregate_id, event_type, payload) VALUES ($1,$2,$3,$4)`,
		id.String(), aggregateID.String(), eventType, body)
	return err
}

const claimSQL = `
WITH c AS (
    SELECT id FROM outbox_events
     WHERE status IN ('PENDING','PROCESSING') AND available_at <= now()
     ORDER BY available_at
     LIMIT $1
       FOR UPDATE SKIP LOCKED)
UPDATE outbox_events o
   SET status = 'PROCESSING', attempts = o.attempts + 1,
       available_at = now() + make_interval(secs => $2::float8)
  FROM c
 WHERE o.id = c.id
RETURNING o.id::text, o.aggregate_id::text, o.event_type, o.payload, o.attempts`

// RunOnce claims one batch, processes it concurrently, and returns how many
// events were handled.
func (r *Relay) RunOnce(ctx context.Context) (int, error) {
	rows, err := r.pool.Query(ctx, claimSQL, r.cfg.BatchSize, r.cfg.Lease.Seconds())
	if err != nil {
		return 0, err
	}
	var events []Event
	for rows.Next() {
		var idTxt, aggTxt string
		var e Event
		if err := rows.Scan(&idTxt, &aggTxt, &e.Type, &e.Payload, &e.Attempts); err != nil {
			rows.Close()
			return 0, err
		}
		e.ID, _ = uuid.Parse(idTxt)
		e.AggregateID, _ = uuid.Parse(aggTxt)
		e.Final = e.Attempts >= r.cfg.MaxAttempts
		events = append(events, e)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}

	var wg sync.WaitGroup
	for _, e := range events {
		wg.Add(1)
		go func(e Event) {
			defer wg.Done()
			r.process(ctx, e)
		}(e)
	}
	wg.Wait()
	return len(events), nil
}

func (r *Relay) process(ctx context.Context, e Event) {
	h, ok := r.handlers[e.Type]
	var err error
	if !ok {
		err = fmt.Errorf("no handler for event type %q", e.Type)
	} else {
		err = h(ctx, e)
	}
	switch {
	case err == nil:
		_, _ = r.pool.Exec(ctx, `UPDATE outbox_events SET status='DONE', processed_at=now(), last_error=NULL WHERE id=$1`, e.ID.String())
	case e.Attempts >= r.cfg.MaxAttempts:
		_, _ = r.pool.Exec(ctx, `UPDATE outbox_events SET status='FAILED', processed_at=now(), last_error=$2 WHERE id=$1`, e.ID.String(), err.Error())
	default:
		backoff := r.cfg.BaseBackoff << (e.Attempts - 1)
		_, _ = r.pool.Exec(ctx, `UPDATE outbox_events SET status='PENDING', last_error=$2,
			available_at = now() + make_interval(secs => $3::float8) WHERE id=$1`, e.ID.String(), err.Error(), backoff.Seconds())
	}
}

// RunUntilIdle processes events until none are PENDING or PROCESSING.
func (r *Relay) RunUntilIdle(ctx context.Context) error {
	for {
		n, err := r.RunOnce(ctx)
		if err != nil {
			return err
		}
		if n > 0 {
			continue
		}
		var open int
		if err := r.pool.QueryRow(ctx, `SELECT count(*) FROM outbox_events WHERE status IN ('PENDING','PROCESSING')`).Scan(&open); err != nil {
			return err
		}
		if open == 0 {
			return nil
		}
		select {
		case <-time.After(2 * time.Millisecond):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Run polls forever until ctx is cancelled.
func (r *Relay) Run(ctx context.Context) error {
	for {
		n, err := r.RunOnce(ctx)
		if err != nil && ctx.Err() == nil {
			return err
		}
		if ctx.Err() != nil {
			return nil
		}
		if n == 0 {
			select {
			case <-time.After(r.cfg.PollInterval):
			case <-ctx.Done():
				return nil
			}
		}
	}
}
