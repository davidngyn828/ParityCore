package saga_test

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/paritycore/paritycore/internal/ledger"
	"github.com/paritycore/paritycore/internal/outbox"
	"github.com/paritycore/paritycore/internal/rails"
	"github.com/paritycore/paritycore/internal/saga"
	"github.com/paritycore/paritycore/internal/testdb"
)

type env struct {
	t                       *testing.T
	pool                    *pgxpool.Pool
	led                     *ledger.Service
	orch                    *saga.Orchestrator
	rail                    *rails.MockRail
	avail, locked, treasury uuid.UUID
	hook                    func(ctx context.Context, r rails.PayoutRequest)
}

func relayCfg() outbox.Config {
	return outbox.Config{BatchSize: 10, Lease: time.Minute, MaxAttempts: 3, BaseBackoff: time.Millisecond, PollInterval: time.Millisecond}
}

func newEnv(t *testing.T, opts rails.MockOptions) *env {
	t.Helper()
	ctx := context.Background()
	pool := testdb.NewMigrated(t)
	if _, err := pool.Exec(ctx, `INSERT INTO assets (code, asset_class, scale) VALUES ('USD','FIAT',2)`); err != nil {
		t.Fatal(err)
	}
	e := &env{t: t, pool: pool, led: ledger.New(pool)}
	opts.Latency = time.Millisecond
	opts.Hook = func(ctx context.Context, r rails.PayoutRequest) {
		if e.hook != nil {
			e.hook(ctx, r)
		}
	}
	e.rail = rails.NewFiatRail(opts)
	e.orch = saga.New(pool, e.led, map[string]rails.Rail{"fiat": e.rail}, 2*time.Second)
	mk := func(typ, sub string, neg bool) uuid.UUID {
		id, err := e.led.CreateAccount(ctx, ledger.AccountSpec{OwnerID: "u1", AccountType: typ, SubType: sub, AssetCode: "USD", AllowNegative: neg})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	e.avail, e.locked, e.treasury = mk("LIABILITY", "AVAILABLE", false), mk("LIABILITY", "LOCKED", false), mk("ASSET", "AVAILABLE", true)
	// fund the user: debit treasury (asset up), credit user available.
	if _, err := e.led.Post(ctx, ledger.Transfer{IdempotencyKey: "fund", ReferenceType: "DEPOSIT", Postings: []ledger.Posting{
		{AccountID: e.treasury, Direction: ledger.DebitDir, Amount: big.NewInt(10_000)},
		{AccountID: e.avail, Direction: ledger.CreditDir, Amount: big.NewInt(10_000)},
	}}); err != nil {
		t.Fatal(err)
	}
	return e
}

func (e *env) request(key string, amount int64) (uuid.UUID, error) {
	return e.orch.RequestPayout(context.Background(), saga.PayoutRequest{
		IdempotencyKey: key, Available: e.avail, Locked: e.locked, Treasury: e.treasury,
		Rail: "fiat", Destination: "acct-1", Amount: big.NewInt(amount)})
}

func (e *env) mustRequest(key string, amount int64) uuid.UUID {
	e.t.Helper()
	id, err := e.request(key, amount)
	if err != nil {
		e.t.Fatal(err)
	}
	return id
}

func (e *env) relay() *outbox.Relay {
	return outbox.NewRelay(e.pool, relayCfg(), map[string]outbox.Handler{saga.EventPayoutRequested: e.orch.Handle})
}

func (e *env) run() {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := e.relay().RunUntilIdle(ctx); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) state(id uuid.UUID) string {
	e.t.Helper()
	var s string
	if err := e.pool.QueryRow(context.Background(), `SELECT state FROM sagas WHERE id=$1`, id.String()).Scan(&s); err != nil {
		e.t.Fatal(err)
	}
	return s
}

func (e *env) bal(id uuid.UUID) int64 {
	e.t.Helper()
	b, err := e.led.Balance(context.Background(), id)
	if err != nil {
		e.t.Fatal(err)
	}
	return b.Int64()
}

func (e *env) count(q string, args ...any) int {
	e.t.Helper()
	var n int
	if err := e.pool.QueryRow(context.Background(), q, args...).Scan(&n); err != nil {
		e.t.Fatal(err)
	}
	return n
}

func (e *env) invariants() {
	e.t.Helper()
	if err := e.led.VerifyInvariants(context.Background()); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) outboxStatus(id uuid.UUID) string {
	e.t.Helper()
	var s string
	if err := e.pool.QueryRow(context.Background(), `SELECT status FROM outbox_events WHERE aggregate_id=$1`, id.String()).Scan(&s); err != nil {
		e.t.Fatal(err)
	}
	return s
}

func decide(f func(attempt int) rails.Outcome) func(string, int) rails.Outcome {
	return func(_ string, attempt int) rails.Outcome { return f(attempt) }
}

func TestRequestPayoutReservesAtomically(t *testing.T) {
	e := newEnv(t, rails.MockOptions{})
	id := e.mustRequest("p1", 1000)
	if e.bal(e.avail) != 9000 || e.bal(e.locked) != 1000 || e.state(id) != "RESERVED" || e.outboxStatus(id) != "PENDING" {
		t.Fatalf("avail=%d locked=%d state=%s outbox=%s", e.bal(e.avail), e.bal(e.locked), e.state(id), e.outboxStatus(id))
	}
	if e.rail.Attempts(id.String()) != 0 {
		t.Fatal("rail must not be called during reservation")
	}
	e.invariants()
}

func TestRequestPayoutInsufficientFundsLeavesNothing(t *testing.T) {
	e := newEnv(t, rails.MockOptions{})
	_, err := e.request("big", 20_000)
	if !errors.Is(err, ledger.ErrInsufficientFunds) {
		t.Fatalf("want ErrInsufficientFunds, got %v", err)
	}
	if e.count(`SELECT count(*) FROM sagas`) != 0 || e.count(`SELECT count(*) FROM outbox_events`) != 0 || e.bal(e.avail) != 10_000 {
		t.Fatal("failed reservation must leave no saga, outbox row or balance change")
	}
}

func TestRequestPayoutIdempotent(t *testing.T) {
	e := newEnv(t, rails.MockOptions{})
	a, b := e.mustRequest("same", 1000), e.mustRequest("same", 1000)
	if a != b || e.count(`SELECT count(*) FROM sagas`) != 1 || e.count(`SELECT count(*) FROM outbox_events`) != 1 || e.bal(e.avail) != 9000 {
		t.Fatalf("a=%s b=%s sagas=%d", a, b, e.count(`SELECT count(*) FROM sagas`))
	}
}

func TestHappyPathSettles(t *testing.T) {
	e := newEnv(t, rails.MockOptions{})
	id := e.mustRequest("p1", 1000)
	e.run()
	if e.state(id) != "SETTLED" || e.bal(e.locked) != 0 || e.bal(e.avail) != 9000 || e.bal(e.treasury) != 9000 {
		t.Fatalf("state=%s locked=%d avail=%d treasury=%d", e.state(id), e.bal(e.locked), e.bal(e.avail), e.bal(e.treasury))
	}
	if e.rail.Executions(id.String()) != 1 || e.outboxStatus(id) != "DONE" {
		t.Fatalf("executions=%d outbox=%s", e.rail.Executions(id.String()), e.outboxStatus(id))
	}
	if e.count(`SELECT count(*) FROM sagas WHERE id=$1 AND settlement_entry_id IS NOT NULL`, id.String()) != 1 {
		t.Fatal("settlement entry not recorded")
	}
	e.invariants()
}

func TestRejectedCompensates(t *testing.T) {
	e := newEnv(t, rails.MockOptions{Decide: decide(func(int) rails.Outcome { return rails.OutcomeReject })})
	id := e.mustRequest("p1", 1000)
	e.run()
	if e.state(id) != "COMPENSATED" || e.bal(e.avail) != 10_000 || e.bal(e.locked) != 0 || e.bal(e.treasury) != 10_000 {
		t.Fatalf("state=%s avail=%d locked=%d treasury=%d", e.state(id), e.bal(e.avail), e.bal(e.locked), e.bal(e.treasury))
	}
	if e.rail.Attempts(id.String()) != 1 {
		t.Fatalf("a definite rejection must not be retried; attempts=%d", e.rail.Attempts(id.String()))
	}
	n := e.count(`SELECT count(*) FROM sagas s JOIN journal_entries c ON c.id = s.compensation_entry_id
		WHERE s.id=$1 AND c.reverses_entry_id = s.reservation_entry_id AND c.reference_type='REVERSAL'`, id.String())
	if n != 1 {
		t.Fatal("compensation must be a REVERSAL entry referencing the reservation")
	}
	e.invariants()
}

func TestTransientTimeoutRetriesThenSettles(t *testing.T) {
	e := newEnv(t, rails.MockOptions{Decide: decide(func(a int) rails.Outcome {
		if a < 3 {
			return rails.OutcomeTimeoutLost
		}
		return rails.OutcomeSettle
	})})
	id := e.mustRequest("p1", 1000)
	e.run()
	if e.state(id) != "SETTLED" || e.rail.Attempts(id.String()) != 3 || e.rail.Executions(id.String()) != 1 {
		t.Fatalf("state=%s attempts=%d executions=%d", e.state(id), e.rail.Attempts(id.String()), e.rail.Executions(id.String()))
	}
	e.invariants()
}

func TestExecutedTimeoutSettlesNeverCompensates(t *testing.T) {
	e := newEnv(t, rails.MockOptions{Decide: decide(func(int) rails.Outcome { return rails.OutcomeTimeoutExecuted })})
	id := e.mustRequest("p1", 1000)
	e.run()
	if e.state(id) != "SETTLED" || e.bal(e.avail) != 9000 || e.bal(e.locked) != 0 || e.rail.Executions(id.String()) != 1 {
		t.Fatalf("state=%s avail=%d locked=%d", e.state(id), e.bal(e.avail), e.bal(e.locked))
	}
	e.invariants()
}

func TestLostTimeoutCompensatesAfterRetries(t *testing.T) {
	e := newEnv(t, rails.MockOptions{Decide: decide(func(int) rails.Outcome { return rails.OutcomeTimeoutLost })})
	id := e.mustRequest("p1", 1000)
	e.run()
	if e.state(id) != "COMPENSATED" || e.bal(e.avail) != 10_000 || e.rail.Attempts(id.String()) != 3 || e.rail.Executions(id.String()) != 0 {
		t.Fatalf("state=%s avail=%d attempts=%d", e.state(id), e.bal(e.avail), e.rail.Attempts(id.String()))
	}
	e.invariants()
}

func TestStatusUnavailableLeavesFundsLockedThenSettleResolves(t *testing.T) {
	e := newEnv(t, rails.MockOptions{
		Decide:    decide(func(int) rails.Outcome { return rails.OutcomeTimeoutExecuted }),
		StatusErr: errors.New("status API down")})
	id := e.mustRequest("p1", 1000)
	e.run()
	if e.state(id) != "RESERVED" || e.bal(e.locked) != 1000 || e.outboxStatus(id) != "FAILED" {
		t.Fatalf("state=%s locked=%d outbox=%s", e.state(id), e.bal(e.locked), e.outboxStatus(id))
	}
	e.rail.SetStatusErr(nil)
	if err := e.orch.Settle(context.Background(), id); err != nil { // what reconciliation will call
		t.Fatal(err)
	}
	if e.state(id) != "SETTLED" || e.bal(e.locked) != 0 {
		t.Fatalf("state=%s locked=%d", e.state(id), e.bal(e.locked))
	}
	e.invariants()
}

func TestDuplicateDeliveryIsNoop(t *testing.T) {
	e := newEnv(t, rails.MockOptions{})
	id := e.mustRequest("p1", 1000)
	e.run()
	entries := e.count(`SELECT count(*) FROM journal_entries`)
	if err := e.orch.Handle(context.Background(), outbox.Event{AggregateID: id, Type: saga.EventPayoutRequested, Final: true}); err != nil {
		t.Fatal(err)
	}
	if e.rail.Attempts(id.String()) != 1 || e.count(`SELECT count(*) FROM journal_entries`) != entries {
		t.Fatal("duplicate delivery must not call the rail or post again")
	}
}

func TestSettleCompensateConflict(t *testing.T) {
	e := newEnv(t, rails.MockOptions{Decide: decide(func(int) rails.Outcome { return rails.OutcomeReject })})
	id := e.mustRequest("p1", 1000)
	e.run()
	if err := e.orch.Settle(context.Background(), id); !errors.Is(err, saga.ErrStateConflict) {
		t.Fatalf("settle after compensate: %v", err)
	}
	e2 := newEnv(t, rails.MockOptions{})
	id2 := e2.mustRequest("p1", 1000)
	e2.run()
	if err := e2.orch.Compensate(context.Background(), id2); !errors.Is(err, saga.ErrStateConflict) {
		t.Fatalf("compensate after settle: %v", err)
	}
	if err := e2.orch.Settle(context.Background(), id2); err != nil { // idempotent
		t.Fatalf("settle twice: %v", err)
	}
}

func TestManyRelaysSettleEachSagaOnce(t *testing.T) {
	e := newEnv(t, rails.MockOptions{})
	const n = 40
	ids := make([]uuid.UUID, n)
	for i := range ids {
		ids[i] = e.mustRequest(fmt.Sprintf("p%d", i), 100)
	}
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			if err := e.relay().RunUntilIdle(ctx); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	for _, id := range ids {
		if e.state(id) != "SETTLED" || e.rail.Executions(id.String()) != 1 || e.rail.Attempts(id.String()) != 1 {
			t.Fatalf("saga %s state=%s executions=%d attempts=%d", id, e.state(id), e.rail.Executions(id.String()), e.rail.Attempts(id.String()))
		}
	}
	if e.bal(e.locked) != 0 || e.bal(e.avail) != 10_000-n*100 {
		t.Fatalf("locked=%d avail=%d", e.bal(e.locked), e.bal(e.avail))
	}
	e.invariants()
}

func TestNoDatabaseLockHeldDuringRailCall(t *testing.T) {
	e := newEnv(t, rails.MockOptions{})
	id := e.mustRequest("p1", 1000)
	var probeErr error
	probed := false
	e.hook = func(ctx context.Context, r rails.PayoutRequest) {
		probed = true
		tx, err := e.pool.Begin(ctx)
		if err != nil {
			probeErr = err
			return
		}
		defer tx.Rollback(ctx) //nolint:errcheck
		_, probeErr = tx.Exec(ctx, `SELECT 1 FROM account_balances WHERE account_id IN ($1,$2,$3) FOR UPDATE NOWAIT`,
			e.avail.String(), e.locked.String(), e.treasury.String())
		if probeErr == nil {
			_, probeErr = tx.Exec(ctx, `SELECT 1 FROM sagas WHERE id=$1 FOR UPDATE NOWAIT`, id.String())
		}
		if probeErr == nil {
			_, probeErr = tx.Exec(ctx, `SELECT 1 FROM outbox_events WHERE aggregate_id=$1 FOR UPDATE NOWAIT`, id.String())
		}
	}
	e.run()
	if !probed || probeErr != nil {
		t.Fatalf("probed=%v: a row was locked during the rail call: %v", probed, probeErr)
	}
}

func TestRequestPayoutRefusedWhenCircuitOpen(t *testing.T) {
	e := newEnv(t, rails.MockOptions{})
	ctx := context.Background()
	if _, err := e.pool.Exec(ctx, `INSERT INTO circuit_breakers (corridor, open, reason) VALUES ('fiat', true, 'test')`); err != nil {
		t.Fatal(err)
	}
	if _, err := e.request("p1", 1000); !errors.Is(err, saga.ErrCircuitOpen) {
		t.Fatalf("want ErrCircuitOpen, got %v", err)
	}
	if e.bal(e.avail) != 10_000 || e.count(`SELECT count(*) FROM sagas`) != 0 {
		t.Fatal("refused payout must leave nothing behind")
	}
	if _, err := e.pool.Exec(ctx, `UPDATE circuit_breakers SET open=false WHERE corridor='fiat'`); err != nil {
		t.Fatal(err)
	}
	if _, err := e.request("p1", 1000); err != nil {
		t.Fatalf("closed breaker must allow payouts: %v", err)
	}
}
