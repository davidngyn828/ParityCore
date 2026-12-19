// Package saga orchestrates two-phase payouts:
//
//	Phase 1 (RequestPayout): one ACID tx moves AVAILABLE -> LOCKED, records the
//	  saga and enqueues an outbox event.
//	Phase 2 (Handle): the outbox relay delivers the event; the orchestrator calls
//	  the external rail with no database lock held.
//	Phase 3: success settles LOCKED -> treasury; definite failure compensates
//	  with a reversal LOCKED -> AVAILABLE.
package saga

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/paritycore/paritycore/internal/ledger"
	"github.com/paritycore/paritycore/internal/outbox"
	"github.com/paritycore/paritycore/internal/rails"
)

const (
	EventPayoutRequested = "EXTERNAL_PAYOUT_REQUESTED"

	StateReserved    = "RESERVED"
	StateSettled     = "SETTLED"
	StateCompensated = "COMPENSATED"
)

// ErrStateConflict: the saga already reached the opposite terminal state.
var ErrStateConflict = errors.New("saga: already in the opposite terminal state")

// ErrCircuitOpen: the corridor's circuit breaker is open; payouts are frozen.
var ErrCircuitOpen = errors.New("saga: corridor circuit breaker is open")

type PayoutRequest struct {
	IdempotencyKey string
	Available      uuid.UUID // user wallet, AVAILABLE sub-account
	Locked         uuid.UUID // user wallet, LOCKED sub-account
	Treasury       uuid.UUID // treasury EXTERNAL_OUTFLOW account
	Rail           string
	Destination    string
	Amount         *big.Int
}

type Orchestrator struct {
	pool        *pgxpool.Pool
	led         *ledger.Service
	rails       map[string]rails.Rail
	railTimeout time.Duration
}

func New(pool *pgxpool.Pool, led *ledger.Service, r map[string]rails.Rail, railTimeout time.Duration) *Orchestrator {
	return &Orchestrator{pool: pool, led: led, rails: r, railTimeout: railTimeout}
}

type sagaRow struct {
	ID                              uuid.UUID
	State, Rail, Destination, Asset string
	Amount                          *big.Int
	Available, Locked, Treasury     uuid.UUID
	ReservationEntry                uuid.UUID
}

// RequestPayout is phase 1: reserve funds and enqueue the external payout.
func (o *Orchestrator) RequestPayout(ctx context.Context, r PayoutRequest) (uuid.UUID, error) {
	if _, ok := o.rails[r.Rail]; !ok {
		return uuid.Nil, fmt.Errorf("unknown rail %q", r.Rail)
	}
	tx, err := o.pool.Begin(ctx)
	if err != nil {
		return uuid.Nil, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	var open bool
	if err := tx.QueryRow(ctx, `SELECT COALESCE((SELECT open FROM circuit_breakers WHERE corridor = $1), false)`, r.Rail).Scan(&open); err != nil {
		return uuid.Nil, err
	}
	if open {
		return uuid.Nil, fmt.Errorf("%w: %s", ErrCircuitOpen, r.Rail)
	}

	asset, err := sharedAsset(ctx, tx, r.Available, r.Locked, r.Treasury)
	if err != nil {
		return uuid.Nil, err
	}
	res, err := o.led.PostTx(ctx, tx, ledger.Transfer{
		IdempotencyKey: r.IdempotencyKey, ReferenceType: "WITHDRAWAL",
		Postings: []ledger.Posting{
			{AccountID: r.Available, Direction: ledger.DebitDir, Amount: r.Amount},
			{AccountID: r.Locked, Direction: ledger.CreditDir, Amount: new(big.Int).Set(r.Amount)},
		}})
	if err != nil {
		return uuid.Nil, err
	}
	if res.Replayed {
		var existing string
		if err := tx.QueryRow(ctx, `SELECT id::text FROM sagas WHERE reservation_entry_id = $1`, res.EntryID.String()).Scan(&existing); err != nil {
			return uuid.Nil, fmt.Errorf("replayed reservation without saga: %w", err)
		}
		return uuid.Parse(existing)
	}

	id, err := uuid.NewV7()
	if err != nil {
		return uuid.Nil, err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO sagas (id, saga_type, state, reservation_entry_id, corridor, rail, destination,
			asset_code, amount, available_account_id, locked_account_id, treasury_account_id)
		VALUES ($1,'PAYOUT','RESERVED',$2,$3,$3,$4,$5,$6::numeric,$7,$8,$9)`,
		id.String(), res.EntryID.String(), r.Rail, r.Destination, asset, r.Amount.String(),
		r.Available.String(), r.Locked.String(), r.Treasury.String()); err != nil {
		return uuid.Nil, err
	}
	if err := outbox.Enqueue(ctx, tx, id, EventPayoutRequested, map[string]string{"saga_id": id.String()}); err != nil {
		return uuid.Nil, err
	}
	return id, tx.Commit(ctx)
}

func sharedAsset(ctx context.Context, tx pgx.Tx, ids ...uuid.UUID) (string, error) {
	strs := make([]string, len(ids))
	for i, id := range ids {
		strs[i] = id.String()
	}
	rows, err := tx.Query(ctx, `SELECT DISTINCT asset_code FROM accounts WHERE id = ANY($1::uuid[])`, strs)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	var assets []string
	for rows.Next() {
		var a string
		if err := rows.Scan(&a); err != nil {
			return "", err
		}
		assets = append(assets, a)
	}
	if err := rows.Err(); err != nil {
		return "", err
	}
	switch {
	case len(assets) == 0:
		return "", ledger.ErrAccountNotFound
	case len(assets) > 1:
		return "", fmt.Errorf("payout accounts span multiple assets: %v", assets)
	}
	return assets[0], nil
}

func (o *Orchestrator) load(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, id uuid.UUID, lock bool) (*sagaRow, error) {
	sql := `SELECT id::text, state, rail, destination, asset_code, amount::text,
		available_account_id::text, locked_account_id::text, treasury_account_id::text, reservation_entry_id::text
		FROM sagas WHERE id = $1`
	if lock {
		sql += ` FOR UPDATE`
	}
	var s sagaRow
	var idT, amtT, a, l, tr, re string
	err := q.QueryRow(ctx, sql, id.String()).Scan(&idT, &s.State, &s.Rail, &s.Destination, &s.Asset, &amtT, &a, &l, &tr, &re)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("saga %s not found", id)
	}
	if err != nil {
		return nil, err
	}
	s.ID, _ = uuid.Parse(idT)
	s.Amount, _ = new(big.Int).SetString(amtT, 10)
	s.Available, _ = uuid.Parse(a)
	s.Locked, _ = uuid.Parse(l)
	s.Treasury, _ = uuid.Parse(tr)
	s.ReservationEntry, _ = uuid.Parse(re)
	return &s, nil
}

// Handle is the outbox handler for EXTERNAL_PAYOUT_REQUESTED (phases 2 and 3).
func (o *Orchestrator) Handle(ctx context.Context, e outbox.Event) error {
	s, err := o.load(ctx, o.pool, e.AggregateID, false)
	if err != nil {
		return err
	}
	if s.State == StateSettled || s.State == StateCompensated {
		return nil // duplicate delivery
	}
	rail, ok := o.rails[s.Rail]
	if !ok {
		return fmt.Errorf("unknown rail %q", s.Rail)
	}

	// No transaction or row lock is open here.
	pctx, cancel := context.WithTimeout(ctx, o.railTimeout)
	err = rail.Payout(pctx, rails.PayoutRequest{Ref: s.ID.String(), Asset: s.Asset, Destination: s.Destination, Amount: s.Amount})
	cancel()

	switch {
	case err == nil:
		return o.Settle(ctx, s.ID)
	case errors.Is(err, rails.ErrRejected):
		return o.Compensate(ctx, s.ID)
	}

	// Ambiguous failure: retry until the last attempt, then ask the rail.
	_, _ = o.pool.Exec(ctx, `UPDATE sagas SET last_error=$2, updated_at=now() WHERE id=$1`, s.ID.String(), err.Error())
	if !e.Final {
		return err
	}
	st, serr := rail.Status(ctx, s.ID.String())
	if serr != nil {
		return fmt.Errorf("payout %s unresolved (%v); status check failed: %w", s.ID, err, serr)
	}
	switch st {
	case rails.StatusSettled:
		return o.Settle(ctx, s.ID)
	case rails.StatusRejected, rails.StatusNotFound:
		return o.Compensate(ctx, s.ID)
	default:
		return fmt.Errorf("payout %s still %s at rail; funds stay locked for reconciliation", s.ID, st)
	}
}

// Settle moves LOCKED -> treasury. Idempotent; ErrStateConflict if compensated.
func (o *Orchestrator) Settle(ctx context.Context, sagaID uuid.UUID) error {
	return o.finish(ctx, sagaID, StateSettled)
}

// Compensate posts a reversal LOCKED -> AVAILABLE. Idempotent; ErrStateConflict if settled.
func (o *Orchestrator) Compensate(ctx context.Context, sagaID uuid.UUID) error {
	return o.finish(ctx, sagaID, StateCompensated)
}

func (o *Orchestrator) finish(ctx context.Context, sagaID uuid.UUID, target string) error {
	tx, err := o.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	s, err := o.load(ctx, tx, sagaID, true)
	if err != nil {
		return err
	}
	switch s.State {
	case target:
		return nil
	case StateReserved:
	case StateSettled, StateCompensated:
		return fmt.Errorf("%w: saga %s is %s, wanted %s", ErrStateConflict, sagaID, s.State, target)
	default:
		return fmt.Errorf("saga %s in state %s cannot move to %s", sagaID, s.State, target)
	}

	var t ledger.Transfer
	var col string
	if target == StateSettled {
		col = "settlement_entry_id"
		t = ledger.Transfer{IdempotencyKey: "saga:" + sagaID.String() + ":settle", ReferenceType: "WITHDRAWAL", Postings: []ledger.Posting{
			{AccountID: s.Locked, Direction: ledger.DebitDir, Amount: s.Amount},
			{AccountID: s.Treasury, Direction: ledger.CreditDir, Amount: new(big.Int).Set(s.Amount)},
		}}
	} else {
		col = "compensation_entry_id"
		rev := s.ReservationEntry
		t = ledger.Transfer{IdempotencyKey: "saga:" + sagaID.String() + ":compensate", ReferenceType: "REVERSAL", ReversesEntryID: &rev, Postings: []ledger.Posting{
			{AccountID: s.Locked, Direction: ledger.DebitDir, Amount: s.Amount},
			{AccountID: s.Available, Direction: ledger.CreditDir, Amount: new(big.Int).Set(s.Amount)},
		}}
	}
	res, err := o.led.PostTx(ctx, tx, t)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE sagas SET state=$2, `+col+`=$3, last_error=NULL, updated_at=now() WHERE id=$1`,
		sagaID.String(), target, res.EntryID.String()); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
