package recon_test

import (
	"context"
	"fmt"
	"math/big"
	"math/rand"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/paritycore/paritycore/internal/ledger"
	"github.com/paritycore/paritycore/internal/recon"
)

// The Chaos Recon Simulator: 1,000 internal payouts against a partner statement
// with dropped records, fee variances, duplicate webhooks, ghost deposits,
// in-transit lag and reference-stripped lines. Everything must be classified
// and the books must tie out to the bank.
func TestChaosReconSimulator(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	rng := rand.New(rand.NewSource(42))

	// Extra funding so 1,000 distinct payouts (~60M cents) are affordable.
	if _, err := e.led.Post(ctx, ledger.Transfer{IdempotencyKey: "chaos-fund", ReferenceType: "DEPOSIT", Postings: []ledger.Posting{
		{AccountID: e.cfg.Treasury["USD"], Direction: ledger.DebitDir, Amount: big.NewInt(100_000_000)},
		{AccountID: e.avail["USD"], Direction: ledger.CreditDir, Amount: big.NewInt(100_000_000)},
	}}); err != nil {
		t.Fatal(err)
	}
	treasury0 := e.bal(e.cfg.Treasury["USD"])

	// 980 settled payouts with distinct amounts spaced beyond the fee tolerance
	// (so fuzzy matching is unambiguous), then 20 left in flight (LOCKED).
	type payout struct {
		id     uuid.UUID
		amount int64
	}
	var settled, inflight []payout
	for i := 0; i < 980; i++ {
		a := int64(10_000 + i*100)
		settled = append(settled, payout{e.payout("USD", a), a})
	}
	e.settle()
	for i := 0; i < 20; i++ {
		a := int64(2_000_000 + i*100)
		inflight = append(inflight, payout{e.payout("USD", a), a})
	}

	perm := rng.Perm(len(settled))
	dropped, stripped, variance, exact := perm[:5], perm[5:20], perm[20:30], perm[30:]
	varDeltas := []int64{25, 25, 25, 25, 25, 25, 25, -10, -10, -10} // net +145

	now := time.Now()
	var recs []recon.Record
	var droppedTotal int64
	for _, i := range dropped {
		droppedTotal += settled[i].amount
	}
	for _, i := range exact {
		recs = append(recs, withIdem(ext(settled[i].id.String(), "USD", settled[i].amount, now), settled[i].id.String()))
	}
	for k, i := range variance {
		recs = append(recs, ext(settled[i].id.String(), "USD", settled[i].amount+varDeltas[k], now))
	}
	for k, i := range stripped {
		recs = append(recs, ext(fmt.Sprintf("bank-line-%d", k), "USD", settled[i].amount, now)) // no reference
	}
	for _, p := range inflight {
		recs = append(recs, ext(p.id.String(), "USD", p.amount, now))
	}
	var dupTotal int64
	for k := 0; k < 3; k++ { // duplicate webhooks of payouts that also arrive normally
		s := settled[exact[k]]
		dupTotal += s.amount
		recs = append(recs, withIdem(ext(fmt.Sprintf("webhook-retry-%d", k), "USD", s.amount, now), s.id.String()))
	}
	ghosts := []int64{12_345, 6_789}
	for k, g := range ghosts {
		recs = append(recs, asIn(ext(fmt.Sprintf("ghost-%d", k), "USD", g, now)))
	}
	rng.Shuffle(len(recs), func(i, j int) { recs[i], recs[j] = recs[j], recs[i] })
	if len(recs) != 1000 {
		t.Fatalf("statement has %d lines, want 1000", len(recs))
	}
	e.ingest("fiat", recs...)

	rep := e.run()

	// --- 100% classification with exact counts per type.
	wantDisc := map[string]int{"UNMATCHED_INTERNAL": 5, "FEE_VARIANCE": 10, "DUPLICATE_SETTLEMENT": 3, "GHOST_CREDIT": 2, "IN_TRANSIT_LAG": 20}
	var totalDisc int
	for typ, want := range wantDisc {
		got := e.n(`SELECT count(*) FROM recon_discrepancies WHERE discrepancy_type=$1`, typ)
		if got != want || rep.Discrepancies[typ] != want {
			t.Errorf("%s: db=%d report=%d want %d", typ, got, rep.Discrepancies[typ], want)
		}
		totalDisc += want
	}
	if e.n(`SELECT count(*) FROM recon_discrepancies`) != totalDisc {
		t.Errorf("unexpected extra discrepancies: %d total", e.n(`SELECT count(*) FROM recon_discrepancies`))
	}
	if rep.Processed != 1000 || rep.Tier1 != 980 || rep.Tier2 != 15 || rep.Quarantined != 3 || rep.Unmatched != 2 {
		t.Errorf("report = %+v", rep)
	}
	if n := e.n(`SELECT count(*) FROM external_transactions WHERE recon_status='NEW'`); n != 0 {
		t.Errorf("%d external records left unclassified", n)
	}
	if n := e.n(`SELECT count(*) FROM sagas s WHERE s.state='SETTLED'
		AND NOT EXISTS (SELECT 1 FROM external_transactions m WHERE m.matched_entry_id=s.reservation_entry_id AND m.recon_status='MATCHED')
		AND NOT EXISTS (SELECT 1 FROM recon_discrepancies d WHERE d.journal_entry_id=s.reservation_entry_id)`); n != 0 {
		t.Errorf("%d settled payouts neither matched nor flagged", n)
	}
	if n := e.n(`SELECT count(*) FROM sagas WHERE state <> 'SETTLED'`); n != 0 || e.bal(e.lock["USD"]) != 0 {
		t.Errorf("%d sagas not settled, locked balance %d", n, e.bal(e.lock["USD"]))
	}

	// --- Breaker and alerts.
	if e.n(`SELECT count(*) FROM circuit_breakers WHERE corridor='fiat' AND open`) != 1 {
		t.Error("dropped records must open the fiat breaker")
	}
	if e.n(`SELECT count(*) FROM alerts WHERE severity='CRITICAL'`) != 5 || e.n(`SELECT count(*) FROM alerts WHERE kind='GHOST_CREDIT'`) != 2 ||
		e.n(`SELECT count(*) FROM alerts WHERE kind='REFUND_WORKFLOW'`) != 3 {
		t.Error("alert counts wrong")
	}

	// --- Accounting ties out.
	if got, want := e.bal(e.cfg.Suspense["USD"]), ghosts[0]+ghosts[1]-dupTotal; got != want {
		t.Errorf("suspense = %d, want %d", got, want)
	}
	if got := e.bal(e.cfg.FeeVariance["USD"]); got != 145 {
		t.Errorf("fee variance expense = %d, want 145", got)
	}
	var extOut, extIn int64
	if err := e.pool.QueryRow(ctx, `SELECT COALESCE(SUM(amount) FILTER (WHERE direction='OUT'),0)::bigint,
		COALESCE(SUM(amount) FILTER (WHERE direction='IN'),0)::bigint FROM external_transactions`).Scan(&extOut, &extIn); err != nil {
		t.Fatal(err)
	}
	// Bank cash = starting cash - partner-reported outflows + inflows. Our treasury
	// is lower than the bank by exactly the settled payouts the partner never
	// reported: the flagged, awaiting-approval gap.
	if got, want := e.bal(e.cfg.Treasury["USD"])+droppedTotal, treasury0-extOut+extIn; got != want {
		t.Errorf("treasury + dropped = %d, want bank cash %d", got, want)
	}
	e.invariants()

	// --- Idempotent: a second run changes nothing.
	discs, alerts, entries := e.n(`SELECT count(*) FROM recon_discrepancies`), e.n(`SELECT count(*) FROM alerts`), e.n(`SELECT count(*) FROM journal_entries`)
	again := e.run()
	if again.Processed != 0 || e.n(`SELECT count(*) FROM recon_discrepancies`) != discs ||
		e.n(`SELECT count(*) FROM alerts`) != alerts || e.n(`SELECT count(*) FROM journal_entries`) != entries {
		t.Errorf("second run changed state: %+v", again)
	}
}
