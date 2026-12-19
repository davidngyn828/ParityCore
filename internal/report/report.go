// Package report builds and renders the operational overview: live balances,
// saga and outbox states, circuit breakers, discrepancies and alerts.
package report

import (
	"context"
	"fmt"
	"io"
	"text/tabwriter"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/paritycore/paritycore/internal/ledger"
)

type BalanceRow struct {
	Owner, Type, SubType, Asset, Balance string
}
type SagaRow struct {
	ID, State, Rail, Asset, Amount string
	UpdatedAt                      time.Time
}
type BreakerRow struct {
	Corridor, Reason string
	Open             bool
	Approvers        []string
}
type DiscRow struct {
	ID, Type, Status, Delta string
	CreatedAt               time.Time
}
type AlertRow struct {
	Severity, Kind, Message string
	CreatedAt               time.Time
}

type Report struct {
	GeneratedAt   time.Time      `json:"generated_at"`
	InvariantsOK  bool           `json:"invariants_ok"`
	InvariantsErr string         `json:"invariants_error,omitempty"`
	Balances      []BalanceRow   `json:"balances"`
	SagaStates    map[string]int `json:"saga_states"`
	RecentSagas   []SagaRow      `json:"recent_sagas"`
	OutboxStates  map[string]int `json:"outbox_states"`
	Breakers      []BreakerRow   `json:"circuit_breakers"`
	Discrepancies []DiscRow      `json:"open_discrepancies"`
	DiscCounts    map[string]int `json:"discrepancy_counts"`
	Alerts        []AlertRow     `json:"unacked_alerts"`
}

func counts(ctx context.Context, pool *pgxpool.Pool, sql string) (map[string]int, error) {
	rows, err := pool.Query(ctx, sql)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]int{}
	for rows.Next() {
		var k string
		var n int
		if err := rows.Scan(&k, &n); err != nil {
			return nil, err
		}
		out[k] = n
	}
	return out, rows.Err()
}

// Build gathers the report. Large tables are summarized or capped.
func Build(ctx context.Context, pool *pgxpool.Pool, led *ledger.Service) (Report, error) {
	r := Report{GeneratedAt: time.Now().UTC()}
	if err := led.VerifyInvariants(ctx); err != nil {
		r.InvariantsErr = err.Error()
	} else {
		r.InvariantsOK = true
	}

	rows, err := pool.Query(ctx, `SELECT a.owner_id, a.account_type, a.sub_type, a.asset_code, b.posted_balance::text
		FROM accounts a JOIN account_balances b ON b.account_id = a.id
		ORDER BY (a.owner_id LIKE 'system:%') DESC, a.owner_id, a.asset_code, a.sub_type LIMIT 100`)
	if err != nil {
		return r, err
	}
	for rows.Next() {
		var b BalanceRow
		if err := rows.Scan(&b.Owner, &b.Type, &b.SubType, &b.Asset, &b.Balance); err != nil {
			rows.Close()
			return r, err
		}
		r.Balances = append(r.Balances, b)
	}
	rows.Close()

	if r.SagaStates, err = counts(ctx, pool, `SELECT state, count(*)::int FROM sagas GROUP BY state`); err != nil {
		return r, err
	}
	if r.OutboxStates, err = counts(ctx, pool, `SELECT status, count(*)::int FROM outbox_events GROUP BY status`); err != nil {
		return r, err
	}
	if r.DiscCounts, err = counts(ctx, pool, `SELECT discrepancy_type || ' / ' || status, count(*)::int FROM recon_discrepancies GROUP BY 1`); err != nil {
		return r, err
	}

	rows, err = pool.Query(ctx, `SELECT id::text, state, COALESCE(rail,''), COALESCE(asset_code,''), COALESCE(amount::text,''), updated_at
		FROM sagas ORDER BY created_at DESC LIMIT 10`)
	if err != nil {
		return r, err
	}
	for rows.Next() {
		var s SagaRow
		if err := rows.Scan(&s.ID, &s.State, &s.Rail, &s.Asset, &s.Amount, &s.UpdatedAt); err != nil {
			rows.Close()
			return r, err
		}
		r.RecentSagas = append(r.RecentSagas, s)
	}
	rows.Close()

	rows, err = pool.Query(ctx, `SELECT corridor, open, COALESCE(reason,''), approved_by FROM circuit_breakers ORDER BY corridor`)
	if err != nil {
		return r, err
	}
	for rows.Next() {
		var b BreakerRow
		if err := rows.Scan(&b.Corridor, &b.Open, &b.Reason, &b.Approvers); err != nil {
			rows.Close()
			return r, err
		}
		r.Breakers = append(r.Breakers, b)
	}
	rows.Close()

	rows, err = pool.Query(ctx, `SELECT id::text, discrepancy_type, status, delta::text, created_at FROM recon_discrepancies
		WHERE status IN ('OPEN','APPROVAL_REQUIRED','QUARANTINED') ORDER BY created_at DESC LIMIT 50`)
	if err != nil {
		return r, err
	}
	for rows.Next() {
		var d DiscRow
		if err := rows.Scan(&d.ID, &d.Type, &d.Status, &d.Delta, &d.CreatedAt); err != nil {
			rows.Close()
			return r, err
		}
		r.Discrepancies = append(r.Discrepancies, d)
	}
	rows.Close()

	rows, err = pool.Query(ctx, `SELECT severity, kind, message, created_at FROM alerts WHERE acked_at IS NULL ORDER BY created_at DESC LIMIT 20`)
	if err != nil {
		return r, err
	}
	for rows.Next() {
		var a AlertRow
		if err := rows.Scan(&a.Severity, &a.Kind, &a.Message, &a.CreatedAt); err != nil {
			rows.Close()
			return r, err
		}
		r.Alerts = append(r.Alerts, a)
	}
	rows.Close()
	return r, rows.Err()
}

// Render writes a human-readable terminal report.
func Render(w io.Writer, r Report) {
	tw := tabwriter.NewWriter(w, 0, 2, 2, ' ', 0)
	fmt.Fprintf(w, "PARITYCORE REPORT  %s\n", r.GeneratedAt.Format(time.RFC3339))
	if r.InvariantsOK {
		fmt.Fprintln(w, "INVARIANTS: OK (debits == credits per asset; balances match postings)")
	} else {
		fmt.Fprintf(w, "INVARIANTS: VIOLATED  %s\n", r.InvariantsErr)
	}

	fmt.Fprintln(w, "\nBALANCES")
	fmt.Fprintln(tw, "OWNER\tTYPE\tSUB\tASSET\tBALANCE")
	for _, b := range r.Balances {
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n", b.Owner, b.Type, b.SubType, b.Asset, b.Balance)
	}
	tw.Flush()

	fmt.Fprintln(w, "\nSAGAS")
	fmt.Fprintln(w, "  states:", stateLine(r.SagaStates))
	fmt.Fprintln(tw, "  ID\tSTATE\tRAIL\tASSET\tAMOUNT\tUPDATED")
	for _, s := range r.RecentSagas {
		fmt.Fprintf(tw, "  %s\t%s\t%s\t%s\t%s\t%s\n", s.ID, s.State, s.Rail, s.Asset, s.Amount, s.UpdatedAt.Format("15:04:05"))
	}
	tw.Flush()

	fmt.Fprintln(w, "\nOUTBOX")
	fmt.Fprintln(w, "  states:", stateLine(r.OutboxStates))

	fmt.Fprintln(w, "\nCIRCUIT BREAKERS")
	if len(r.Breakers) == 0 {
		fmt.Fprintln(w, "  none")
	}
	for _, b := range r.Breakers {
		state := "closed"
		if b.Open {
			state = "OPEN"
		}
		fmt.Fprintf(w, "  %-10s %-6s approvers=%v  %s\n", b.Corridor, state, b.Approvers, b.Reason)
	}

	fmt.Fprintln(w, "\nDISCREPANCIES")
	fmt.Fprintln(w, "  by type/status:", stateLine(r.DiscCounts))
	fmt.Fprintln(tw, "  ID\tTYPE\tSTATUS\tDELTA")
	for _, d := range r.Discrepancies {
		fmt.Fprintf(tw, "  %s\t%s\t%s\t%s\n", d.ID, d.Type, d.Status, d.Delta)
	}
	tw.Flush()

	fmt.Fprintln(w, "\nALERTS")
	if len(r.Alerts) == 0 {
		fmt.Fprintln(w, "  none")
	}
	for _, a := range r.Alerts {
		fmt.Fprintf(w, "  [%s] %s: %s\n", a.Severity, a.Kind, a.Message)
	}
}

func stateLine(m map[string]int) string {
	if len(m) == 0 {
		return "none"
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sortStrings(keys)
	s := ""
	for _, k := range keys {
		s += fmt.Sprintf("%s=%d  ", k, m[k])
	}
	return s
}

func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}
