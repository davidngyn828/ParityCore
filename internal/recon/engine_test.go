package recon_test

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/paritycore/paritycore/internal/ledger"
	"github.com/paritycore/paritycore/internal/outbox"
	"github.com/paritycore/paritycore/internal/rails"
	"github.com/paritycore/paritycore/internal/recon"
	"github.com/paritycore/paritycore/internal/saga"
	"github.com/paritycore/paritycore/internal/testdb"
)

type env struct {
	t     *testing.T
	pool  *pgxpool.Pool
	led   *ledger.Service
	orch  *saga.Orchestrator
	eng   *recon.Engine
	cfg   recon.Config
	avail map[string]uuid.UUID
	lock  map[string]uuid.UUID
	seq   int
	batch int
}

func newEnv(t *testing.T) *env {
	t.Helper()
	ctx := context.Background()
	pool := testdb.NewMigrated(t)
	if _, err := pool.Exec(ctx, `INSERT INTO assets VALUES ('USD','FIAT',2),('BTC','CRYPTO',8)`); err != nil {
		t.Fatal(err)
	}
	e := &env{t: t, pool: pool, led: ledger.New(pool), avail: map[string]uuid.UUID{}, lock: map[string]uuid.UUID{}}
	cfg, err := recon.Bootstrap(ctx, e.led, pool)
	if err != nil {
		t.Fatal(err)
	}
	e.cfg = cfg
	r := map[string]rails.Rail{
		"fiat":   rails.NewFiatRail(rails.MockOptions{Latency: time.Microsecond}),
		"crypto": rails.NewCryptoCustody(rails.MockOptions{Latency: time.Microsecond}),
	}
	e.orch = saga.New(pool, e.led, r, 2*time.Second)
	e.eng = recon.NewEngine(pool, e.led, e.orch, cfg)
	for _, asset := range []string{"USD", "BTC"} {
		mk := func(sub string) uuid.UUID {
			id, err := e.led.CreateAccount(ctx, ledger.AccountSpec{OwnerID: "u1", AccountType: "LIABILITY", SubType: sub, AssetCode: asset})
			if err != nil {
				t.Fatal(err)
			}
			return id
		}
		e.avail[asset], e.lock[asset] = mk("AVAILABLE"), mk("LOCKED")
		if _, err := e.led.Post(ctx, ledger.Transfer{IdempotencyKey: "fund-" + asset, ReferenceType: "DEPOSIT", Postings: []ledger.Posting{
			{AccountID: cfg.Treasury[asset], Direction: ledger.DebitDir, Amount: big.NewInt(10_000_000)},
			{AccountID: e.avail[asset], Direction: ledger.CreditDir, Amount: big.NewInt(10_000_000)},
		}}); err != nil {
			t.Fatal(err)
		}
	}
	return e
}

func (e *env) rail(asset string) string {
	if asset == "BTC" {
		return "crypto"
	}
	return "fiat"
}

// payout reserves a payout (saga stays RESERVED until settle() runs the relay).
func (e *env) payout(asset string, amount int64) uuid.UUID {
	e.t.Helper()
	e.seq++
	id, err := e.orch.RequestPayout(context.Background(), saga.PayoutRequest{
		IdempotencyKey: fmt.Sprintf("pay-%d", e.seq), Available: e.avail[asset], Locked: e.lock[asset],
		Treasury: e.cfg.Treasury[asset], Rail: e.rail(asset), Destination: "d", Amount: big.NewInt(amount)})
	if err != nil {
		e.t.Fatal(err)
	}
	return id
}

func (e *env) settle() {
	e.t.Helper()
	r := outbox.NewRelay(e.pool, outbox.Config{BatchSize: 50, MaxAttempts: 3, BaseBackoff: time.Millisecond},
		map[string]outbox.Handler{saga.EventPayoutRequested: e.orch.Handle})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if err := r.RunUntilIdle(ctx); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) settledPayout(asset string, amount int64) uuid.UUID {
	id := e.payout(asset, amount)
	e.settle()
	return id
}

func (e *env) setCreatedAt(id uuid.UUID, at time.Time) {
	e.t.Helper()
	if _, err := e.pool.Exec(context.Background(), `UPDATE sagas SET created_at=$2 WHERE id=$1`, id.String(), at); err != nil {
		e.t.Fatal(err)
	}
}

func ext(ref, asset string, amount int64, at time.Time) recon.Record {
	return recon.Record{ExternalRef: ref, Asset: asset, Amount: big.NewInt(amount), Fee: new(big.Int), SettledAt: at, Direction: "OUT", Raw: []byte(`{}`)}
}

func withIdem(r recon.Record, idem string) recon.Record { r.IdempotencyRef = &idem; return r }
func asIn(r recon.Record) recon.Record                  { r.Direction = "IN"; return r }

func (e *env) ingest(partner string, recs ...recon.Record) {
	e.t.Helper()
	e.batch++
	if _, err := recon.Ingest(context.Background(), e.pool, partner, fmt.Sprintf("b%d", e.batch), recs); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) run() recon.Report {
	e.t.Helper()
	rep, err := e.eng.Run(context.Background())
	if err != nil {
		e.t.Fatal(err)
	}
	return rep
}

func (e *env) n(q string, args ...any) int {
	e.t.Helper()
	var n int
	if err := e.pool.QueryRow(context.Background(), q, args...).Scan(&n); err != nil {
		e.t.Fatal(err)
	}
	return n
}

func (e *env) disc(typ, status string) int {
	return e.n(`SELECT count(*) FROM recon_discrepancies WHERE discrepancy_type=$1 AND status=$2`, typ, status)
}

func (e *env) extStatus(ref string) (string, int) {
	e.t.Helper()
	var st string
	var tier *int
	if err := e.pool.QueryRow(context.Background(), `SELECT recon_status, match_tier FROM external_transactions WHERE external_ref=$1`, ref).Scan(&st, &tier); err != nil {
		e.t.Fatal(err)
	}
	if tier == nil {
		return st, 0
	}
	return st, *tier
}

func (e *env) bal(id uuid.UUID) int64 {
	e.t.Helper()
	b, err := e.led.Balance(context.Background(), id)
	if err != nil {
		e.t.Fatal(err)
	}
	return b.Int64()
}

func (e *env) sagaState(id uuid.UUID) string {
	e.t.Helper()
	var s string
	if err := e.pool.QueryRow(context.Background(), `SELECT state FROM sagas WHERE id=$1`, id.String()).Scan(&s); err != nil {
		e.t.Fatal(err)
	}
	return s
}

func (e *env) invariants() {
	e.t.Helper()
	if err := e.led.VerifyInvariants(context.Background()); err != nil {
		e.t.Fatal(err)
	}
}

func TestDefaultTolerance(t *testing.T) {
	cases := []struct {
		class string
		scale int
		want  int64
	}{{"FIAT", 2, 50}, {"CRYPTO", 8, 10_000}, {"CRYPTO", 4, 1}, {"CRYPTO", 2, 0}}
	for _, c := range cases {
		if got := recon.DefaultTolerance(c.class, c.scale); got.Int64() != c.want {
			t.Fatalf("%s/%d = %v want %d", c.class, c.scale, got, c.want)
		}
	}
	if got := recon.DefaultTolerance("CRYPTO", 18); got.String() != "100000000000000" {
		t.Fatalf("ETH tolerance = %v", got)
	}
}

func TestTier1ExactMatchByRef(t *testing.T) {
	e := newEnv(t)
	id := e.settledPayout("USD", 1000)
	e.ingest("fiat", ext(id.String(), "USD", 1000, time.Now()))
	rep := e.run()
	st, tier := e.extStatus(id.String())
	if st != "MATCHED" || tier != 1 || rep.Tier1 != 1 || e.n(`SELECT count(*) FROM recon_discrepancies`) != 0 {
		t.Fatalf("st=%s tier=%d rep=%+v", st, tier, rep)
	}
}

func TestTier1MatchByReservationIdempotencyKey(t *testing.T) {
	e := newEnv(t)
	e.settledPayout("USD", 1000) // idempotency key "pay-1"
	e.ingest("fiat", ext("pay-1", "USD", 1000, time.Now()))
	e.run()
	if st, tier := e.extStatus("pay-1"); st != "MATCHED" || tier != 1 {
		t.Fatalf("st=%s tier=%d", st, tier)
	}
}

func TestTier2FiatBusinessDayWindow(t *testing.T) {
	e := newEnv(t)
	mon := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC) // Monday
	in, out := e.settledPayout("USD", 1111), e.settledPayout("USD", 2222)
	e.setCreatedAt(in, mon)
	e.setCreatedAt(out, mon)
	e.ingest("fiat",
		ext("strip-in", "USD", 1111, mon.Add(3*24*time.Hour)),  // Thursday: 3 business days
		ext("strip-out", "USD", 2222, mon.Add(4*24*time.Hour))) // Friday: 4 business days
	rep := e.run()
	if st, tier := e.extStatus("strip-in"); st != "MATCHED" || tier != 2 {
		t.Fatalf("in-window: st=%s tier=%d", st, tier)
	}
	if st, _ := e.extStatus("strip-out"); st != "UNMATCHED" || rep.Tier2 != 1 {
		t.Fatalf("out-of-window: st=%s rep=%+v", st, rep)
	}
}

func TestTier2CryptoFifteenMinuteWindow(t *testing.T) {
	e := newEnv(t)
	base := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	a, b := e.settledPayout("BTC", 500), e.settledPayout("BTC", 700)
	e.setCreatedAt(a, base)
	e.setCreatedAt(b, base)
	e.ingest("crypto", ext("tx-a", "BTC", 500, base.Add(10*time.Minute)), ext("tx-b", "BTC", 700, base.Add(20*time.Minute)))
	e.run()
	if st, tier := e.extStatus("tx-a"); st != "MATCHED" || tier != 2 {
		t.Fatalf("10m: st=%s tier=%d", st, tier)
	}
	if st, _ := e.extStatus("tx-b"); st != "UNMATCHED" {
		t.Fatalf("20m must not match: %s", st)
	}
}

func TestInTransitLagSettlesSaga(t *testing.T) {
	e := newEnv(t)
	id := e.payout("USD", 1000) // stays RESERVED / LOCKED
	e.ingest("fiat", ext(id.String(), "USD", 1000, time.Now()))
	e.run()
	if e.sagaState(id) != "SETTLED" || e.bal(e.lock["USD"]) != 0 || e.disc("IN_TRANSIT_LAG", "AUTO_RESOLVED") != 1 {
		t.Fatalf("state=%s locked=%d", e.sagaState(id), e.bal(e.lock["USD"]))
	}
	if e.n(`SELECT count(*) FROM recon_discrepancies d JOIN sagas s ON s.settlement_entry_id = d.resolution_entry_id WHERE s.id=$1`, id.String()) != 1 {
		t.Fatal("lag discrepancy must reference the settlement entry")
	}
	e.invariants()
}

func TestFeeVarianceWithinTolerancePostsBalancingEntry(t *testing.T) {
	e := newEnv(t)
	more, less := e.settledPayout("USD", 10_000), e.settledPayout("USD", 20_000)
	tBefore := e.bal(e.cfg.Treasury["USD"])
	e.ingest("fiat", ext(more.String(), "USD", 10_025, time.Now()), ext(less.String(), "USD", 19_990, time.Now()))
	e.run()
	if e.disc("FEE_VARIANCE", "AUTO_RESOLVED") != 2 {
		t.Fatalf("want 2 auto-resolved variances")
	}
	if got := e.bal(e.cfg.FeeVariance["USD"]); got != 15 { // +25 -10
		t.Fatalf("fee variance expense = %d, want 15", got)
	}
	if got := e.bal(e.cfg.Treasury["USD"]); got != tBefore-15 { // bank paid 15 more in total
		t.Fatalf("treasury moved by %d, want -15", got-tBefore)
	}
	if e.n(`SELECT count(*) FROM circuit_breakers WHERE open`) != 0 {
		t.Fatal("tolerable variance must not open a breaker")
	}
	e.invariants()
}

func TestVarianceOverToleranceOpensBreakerAndPostsNothing(t *testing.T) {
	e := newEnv(t)
	id := e.settledPayout("USD", 10_000)
	entries := e.n(`SELECT count(*) FROM journal_entries`)
	e.ingest("fiat", ext(id.String(), "USD", 10_100, time.Now())) // +100 > 50
	e.run()
	if e.disc("CRITICAL_BREAK", "APPROVAL_REQUIRED") != 1 || e.n(`SELECT count(*) FROM journal_entries`) != entries {
		t.Fatal("over-threshold variance must be flagged without posting")
	}
	if e.n(`SELECT count(*) FROM circuit_breakers WHERE corridor='fiat' AND open`) != 1 ||
		e.n(`SELECT count(*) FROM alerts WHERE severity='CRITICAL'`) != 1 {
		t.Fatal("breaker and CRITICAL alert expected")
	}
}

func TestGhostCreditGoesToSuspense(t *testing.T) {
	e := newEnv(t)
	tBefore := e.bal(e.cfg.Treasury["USD"])
	e.ingest("fiat", asIn(ext("ghost-1", "USD", 5000, time.Now())))
	e.run()
	if e.disc("GHOST_CREDIT", "AUTO_RESOLVED") != 1 || e.bal(e.cfg.Suspense["USD"]) != 5000 || e.bal(e.cfg.Treasury["USD"]) != tBefore+5000 {
		t.Fatalf("suspense=%d", e.bal(e.cfg.Suspense["USD"]))
	}
	if e.n(`SELECT count(*) FROM alerts WHERE severity='HIGH' AND kind='GHOST_CREDIT'`) != 1 || e.n(`SELECT count(*) FROM circuit_breakers`) != 0 {
		t.Fatal("HIGH alert and no breaker expected")
	}
	e.invariants()
}

func TestDuplicateSettlementQuarantined(t *testing.T) {
	e := newEnv(t)
	id := e.settledPayout("USD", 1000)
	tBefore := e.bal(e.cfg.Treasury["USD"])
	e.ingest("fiat",
		withIdem(ext(id.String(), "USD", 1000, time.Now()), "idem-1"),
		withIdem(ext("webhook-dup", "USD", 1000, time.Now()), "idem-1"))
	e.run()
	if st, _ := e.extStatus(id.String()); st != "MATCHED" {
		t.Fatalf("first must match, got %s", st)
	}
	if st, _ := e.extStatus("webhook-dup"); st != "QUARANTINED" {
		t.Fatalf("duplicate must be quarantined, got %s", st)
	}
	if e.disc("DUPLICATE_SETTLEMENT", "QUARANTINED") != 1 || e.bal(e.cfg.Suspense["USD"]) != -1000 || e.bal(e.cfg.Treasury["USD"]) != tBefore-1000 {
		t.Fatalf("suspense=%d", e.bal(e.cfg.Suspense["USD"]))
	}
	if e.n(`SELECT count(*) FROM alerts WHERE kind='REFUND_WORKFLOW'`) != 1 {
		t.Fatal("refund workflow alert expected")
	}
	e.invariants()
}

func TestDroppedPayoutOpensBreakerBlocksPayoutsAndNeedsTwoApprovers(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	e.settledPayout("USD", 1000) // partner statement never mentions it
	e.run()
	if e.disc("UNMATCHED_INTERNAL", "APPROVAL_REQUIRED") != 1 || e.n(`SELECT count(*) FROM circuit_breakers WHERE corridor='fiat' AND open`) != 1 {
		t.Fatal("dropped record must open the corridor breaker")
	}
	_, err := e.orch.RequestPayout(ctx, saga.PayoutRequest{IdempotencyKey: "blocked", Available: e.avail["USD"], Locked: e.lock["USD"],
		Treasury: e.cfg.Treasury["USD"], Rail: "fiat", Destination: "d", Amount: big.NewInt(1)})
	if !errors.Is(err, saga.ErrCircuitOpen) {
		t.Fatalf("payouts must be frozen, got %v", err)
	}
	if closed, err := recon.ApproveBreak(ctx, e.pool, "fiat", "alice"); err != nil || closed {
		t.Fatalf("one approver: closed=%v err=%v", closed, err)
	}
	if closed, err := recon.ApproveBreak(ctx, e.pool, "fiat", "alice"); err != nil || closed {
		t.Fatalf("same approver twice must not close: closed=%v err=%v", closed, err)
	}
	if closed, err := recon.ApproveBreak(ctx, e.pool, "fiat", "bob"); err != nil || !closed {
		t.Fatalf("second approver must close: closed=%v err=%v", closed, err)
	}
	if _, err := e.orch.RequestPayout(ctx, saga.PayoutRequest{IdempotencyKey: "ok", Available: e.avail["USD"], Locked: e.lock["USD"],
		Treasury: e.cfg.Treasury["USD"], Rail: "fiat", Destination: "d", Amount: big.NewInt(1)}); err != nil {
		t.Fatalf("payouts must resume: %v", err)
	}
	if _, err := recon.ApproveBreak(ctx, e.pool, "fiat", "carol"); err == nil {
		t.Fatal("approving a closed breaker must error")
	}
}

func TestRerunIsNoop(t *testing.T) {
	e := newEnv(t)
	id := e.settledPayout("USD", 10_000)
	e.settledPayout("USD", 4000) // dropped
	e.ingest("fiat",
		ext(id.String(), "USD", 10_025, time.Now()),
		asIn(ext("ghost", "USD", 700, time.Now())),
		withIdem(ext("dup-a", "USD", 50, time.Now()), "i"), withIdem(ext("dup-b", "USD", 50, time.Now()), "i"))
	first := e.run()
	discs, alerts, entries := e.n(`SELECT count(*) FROM recon_discrepancies`), e.n(`SELECT count(*) FROM alerts`), e.n(`SELECT count(*) FROM journal_entries`)
	second := e.run()
	if second.Processed != 0 || e.n(`SELECT count(*) FROM recon_discrepancies`) != discs ||
		e.n(`SELECT count(*) FROM alerts`) != alerts || e.n(`SELECT count(*) FROM journal_entries`) != entries {
		t.Fatalf("rerun changed state: first=%+v second=%+v", first, second)
	}
	e.invariants()
}

func TestRunRefusesConcurrentRun(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	conn, err := e.pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, int64(recon.AdvisoryLockKey)); err != nil {
		t.Fatal(err)
	}
	if _, err := e.eng.Run(ctx); !errors.Is(err, recon.ErrRunInProgress) {
		t.Fatalf("want ErrRunInProgress, got %v", err)
	}
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_unlock($1)`, int64(recon.AdvisoryLockKey)); err != nil {
		t.Fatal(err)
	}
	conn.Release()
	if _, err := e.eng.Run(ctx); err != nil {
		t.Fatalf("run after unlock: %v", err)
	}
}
